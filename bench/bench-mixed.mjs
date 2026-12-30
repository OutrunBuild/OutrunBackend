// Mixed-workload benchmark: the real price and structure lanes plus
// recompute/reconcile-shaped writers, frontend readers, and periodic long
// queries holding pool clients. It answers the questions the single-lane pass
// cannot: lock contention between lanes, pool starvation, read latency under
// concurrent writes, and whether the batched price write ever puts another
// verse's values on a row.
//
// Fake external reads: the price reader returns the candidate ids and no
// pools; the structure reader returns one page built from the seeded rows;
// the readiness probe is answered by a local HTTP stub. No Graph/RPC latency
// is measured. The consistency check recomputes every sampled genesis verse
// from its stored legs and fails the run on any mismatch.
//
// Usage (env vars):
//   RATE=2000 CANDIDATES=50000 DURATION_SEC=1800 POOL_MAX=8
//   STRUCTURE_VERSES=2000 STRUCTURE_INTERVAL_MS=30000
//   RECOMPUTE_PER_SEC=10 RECONCILE_PER_SEC=20 READERS=4
//   LONG_SCANS=3 CHECK_SAMPLE=5000
import { createServer } from 'node:http';

import { Pool } from 'pg';

import { loadConfig } from '../src/config.ts';
import { createDatabasePool, queryLong } from '../src/db.ts';
import { createDirtyStore } from '../src/ingest/dirty.ts';
import { createWatermarkStore } from '../src/ingest/watermark.ts';
import { runPriceLane } from '../src/lanes/price.ts';
import { runRollupLane } from '../src/lanes/rollup.ts';
import { runStructureLane } from '../src/lanes/structure.ts';
import { chainMarketCap, storedLeverageDebt, sumMarketCap } from '../src/metrics/derive.ts';
import { createSharedWritePacer } from '../src/pacing.ts';
import { DATABASE_URL, RANK_SQL, quantiles, requireDestructive } from './common.mjs';

requireDestructive('bench-mixed zeroes stored volumes and truncates APR state');

const RATE = Number(process.env.RATE ?? 2000);
const CANDIDATES = Number(process.env.CANDIDATES ?? 50000);
const DURATION_SEC = Number(process.env.DURATION_SEC ?? 1800);
const POOL_MAX = Number(process.env.POOL_MAX ?? 8);
const STRUCTURE_VERSES = Number(process.env.STRUCTURE_VERSES ?? 2000);
const STRUCTURE_INTERVAL_MS = Number(process.env.STRUCTURE_INTERVAL_MS ?? 30000);
const RECOMPUTE_PER_SEC = Number(process.env.RECOMPUTE_PER_SEC ?? 10);
const RECONCILE_PER_SEC = Number(process.env.RECONCILE_PER_SEC ?? 20);
const READERS = Number(process.env.READERS ?? 4);
const LONG_SCANS = Number(process.env.LONG_SCANS ?? 3);
const LONG_SCAN_INTERVAL_MS = Number(process.env.LONG_SCAN_INTERVAL_MS ?? 20000);
const LONG_SCAN_HOLD_MS = Number(process.env.LONG_SCAN_HOLD_MS ?? 2000);
const ROLLUP_INTERVAL_MS = Number(process.env.ROLLUP_INTERVAL_MS ?? 60000);
const CHECK_SAMPLE = Number(process.env.CHECK_SAMPLE ?? 5000);
const CHAIN = 421614;
const WRITE_BATCH_VERSES = 100;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function chunks(items, size) {
  const out = [];
  for (let i = 0; i < items.length; i += size) out.push(items.slice(i, i + size));
  return out;
}

const logCounts = { warn: 0, error: 0, messages: new Map() };
function bump(message) {
  if (typeof message !== 'string') return;
  logCounts.messages.set(message, (logCounts.messages.get(message) ?? 0) + 1);
}
const logger = {
  info() {},
  debug() {},
  trace() {},
  fatal() {},
  warn(first, second) {
    logCounts.warn += 1;
    bump(typeof second === 'string' ? second : first);
  },
  error(first, second) {
    logCounts.error += 1;
    bump(typeof second === 'string' ? second : first);
  },
};

const toSeconds = (value) => (value === null ? 0n : BigInt(Math.floor(value.getTime() / 1000)));

async function loadStructurePage(pool, limit, raiseAssets) {
  const { rows } = await pool.query(
    `SELECT m.verse_id::text AS verse_id, m.chain_id, m.stage,
            m.genesis_raised::text AS genesis_raised,
            m.leverage_interest::text AS leverage_interest,
            m.leverage_debt::text AS leverage_debt,
            m.preorder_raised::text AS preorder_raised,
            m.local_holders, m.created_at, m.ends_at, m.unlocks_at,
            t.raise_asset, t.flash_genesis, t.landed_chain_ids
     FROM verse_metrics m
     JOIN verse_totals t ON t.verse_id = m.verse_id
     WHERE m.chain_id = $1 AND m.verse_id <= $2
     ORDER BY m.verse_id
     LIMIT $3`,
    [CHAIN, CANDIDATES, limit],
  );
  const out = [];
  for (const row of rows) {
    const uAsset = raiseAssets.get(row.raise_asset);
    if (uAsset === undefined) continue;
    out.push({ row, uAsset });
  }
  return out;
}

function toGraphVerse(verse, lastActivityAt) {
  const { row } = verse;
  return {
    id: `${CHAIN}-${row.verse_id}`,
    chainId: CHAIN,
    verseId: BigInt(row.verse_id),
    uAsset: verse.uAsset,
    stage: row.stage,
    flashGenesis: row.flash_genesis,
    genesisRaised: BigInt(row.genesis_raised),
    leverageInterest: BigInt(row.leverage_interest),
    leveragedDebt: row.leverage_debt === null ? 0n : BigInt(row.leverage_debt),
    preorderRaised: BigInt(row.preorder_raised),
    participantCount: row.local_holders ?? 0,
    endTime: toSeconds(row.ends_at),
    unlockTime: toSeconds(row.unlocks_at),
    registeredAtTimestamp: toSeconds(row.created_at),
    omnichainIds: row.landed_chain_ids.map((chainId) => BigInt(chainId)),
    lastActivityAt,
  };
}

/** The scoped dirty view the loopback recompute path uses: one forced price row. */
function scopedDirtyStore(base, chainId, verseId) {
  const forced = (lane) => ({
    chainId,
    verseId,
    lane,
    attempts: 0,
    nextAttemptAt: new Date(0),
    lastError: null,
  });
  return {
    enqueueDirty: (nextChainId, nextVerseId, lane) =>
      base.enqueueDirty(nextChainId, nextVerseId, lane),
    invalidateDirty: (rows) => base.invalidateDirty(rows),
    async takeDirty(lane, limit) {
      if (limit <= 0) return [];
      return [forced(lane)];
    },
    markDirtyFailed: (rows, error) => base.markDirtyFailed(rows, error),
    clearDirty: (rows, settledAt) => base.clearDirty(rows, settledAt),
  };
}

const RECONCILE_SQL = `
WITH updated AS (
  UPDATE verse_metrics
  SET local_supply = $3::numeric, updated_at = now()
  WHERE chain_id = $1 AND verse_id = $2::numeric
  RETURNING verse_id
)
INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
SELECT $1::int, updated.verse_id, 'price', 0, now()
FROM updated
ON CONFLICT (chain_id, verse_id, lane) DO UPDATE
SET invalidated_at = now(),
    attempts = CASE WHEN dirty.attempts >= $4::int THEN 0 ELSE dirty.attempts END,
    next_attempt_at = CASE WHEN dirty.attempts >= $4::int THEN now() ELSE dirty.next_attempt_at END`;

async function checkConsistency(pool, verseIds) {
  let checked = 0;
  let mismatches = 0;
  const examples = [];
  const record = (example) => {
    mismatches += 1;
    if (examples.length < 10) examples.push(example);
  };

  for (const chunk of chunks(verseIds, 500)) {
    const { rows } = await pool.query(
      `SELECT m.verse_id::text AS verse_id, m.chain_id, m.stage,
              m.genesis_raised::text AS genesis_raised,
              m.leverage_interest::text AS leverage_interest,
              m.leverage_debt::text AS leverage_debt,
              m.preorder_raised::text AS preorder_raised,
              m.chain_market_cap_uasset::text AS chain_market_cap,
              t.landed_chain_ids, t.market_cap_uasset::text AS market_cap
       FROM verse_metrics m
       JOIN verse_totals t ON t.verse_id = m.verse_id
       WHERE m.verse_id = ANY($1::numeric[])
       ORDER BY m.verse_id, m.chain_id`,
      [chunk],
    );
    const byVerse = new Map();
    for (const row of rows) {
      const key = String(row.verse_id);
      const list = byVerse.get(key) ?? [];
      list.push(row);
      byVerse.set(key, list);
    }
    for (const [verseId, verseRows] of byVerse) {
      // Only genesis-only verses are checked: for locked/unlocked the fake
      // pool reader has no price, so the lane keeps the stored value.
      if (verseRows.some((row) => row.stage !== 'genesis')) continue;
      const landed = new Set();
      for (const row of verseRows) for (const chainId of row.landed_chain_ids) landed.add(chainId);
      const byChain = new Map(verseRows.map((row) => [row.chain_id, row]));
      const orderedChains = [...landed].sort((a, b) => a - b);
      const contributions = [];
      let complete = true;
      for (const chainId of orderedChains) {
        const row = byChain.get(chainId);
        if (row === undefined) {
          complete = false;
          break;
        }
        const interest = BigInt(row.leverage_interest);
        const legs = {
          normal: BigInt(row.genesis_raised),
          leverage: interest,
          leverageDebt: storedLeverageDebt(
            row.leverage_debt === null ? null : BigInt(row.leverage_debt),
            interest,
          ),
          preorder: BigInt(row.preorder_raised),
        };
        contributions.push({ stage: 'genesis', legs, valueOrNull: null });
      }
      if (!complete) continue;
      checked += 1;
      const expectedTotal = sumMarketCap(contributions).toString();
      if (verseRows[0]?.market_cap !== expectedTotal) {
        record({
          verseId,
          field: 'verse_totals.market_cap_uasset',
          expected: expectedTotal,
          actual: verseRows[0]?.market_cap ?? null,
        });
      }
      for (let index = 0; index < orderedChains.length; index += 1) {
        const chainId = orderedChains[index];
        const row = byChain.get(chainId);
        if (row === undefined) continue;
        const expected = chainMarketCap('genesis', contributions[index].legs, null);
        const actual = row.chain_market_cap;
        if ((expected === null ? null : expected.toString()) !== actual) {
          record({
            verseId,
            chainId,
            field: 'verse_metrics.chain_market_cap_uasset',
            expected: expected === null ? null : expected.toString(),
            actual,
          });
        }
      }
    }
  }
  return { sampled: verseIds.length, checked, mismatches, examples };
}

async function main() {
  // The structure lane probes the configured subgraph endpoint at every round
  // start even with a fake reader; answer that one query locally.
  const stub = createServer((request, response) => {
    request.resume();
    request.on('end', () => {
      response.writeHead(200, { 'content-type': 'application/json' });
      response.end(
        JSON.stringify({
          data: { verses: [{ lastActivityAt: '1', totalLeveragedDebt: '0' }] },
        }),
      );
    });
  });
  await new Promise((resolve) => stub.listen(0, '127.0.0.1', resolve));
  const address = stub.address();
  if (address === null || typeof address === 'string') throw new Error('stub did not bind');
  const subgraphUrl = `http://127.0.0.1:${address.port}/graphql`;

  const config = loadConfig({
    DATABASE_URL,
    RECOMPUTE_TOKEN: 'bench',
    SUBGRAPH_URL_421614: subgraphUrl,
    SUBGRAPH_URL_84532: subgraphUrl,
    SUBGRAPH_URL_11155111: subgraphUrl,
    WRITE_RATE: String(RATE),
  });

  const pool = createDatabasePool(DATABASE_URL, POOL_MAX);
  // The synthetic seed carries fake nonzero volumes; clear them so the first
  // rollup round measures the local-window steady state, not a one-time decay.
  // The runner also does this before its VACUUM so the dead tuples are cleaned.
  await queryLong(
    pool,
    'UPDATE verse_totals SET volume_uasset_24h = 0 WHERE volume_uasset_24h <> 0',
  );
  // A previous run's persisted APR state (failure streak, watermarks) must not
  // carry into this pass; the fake reader supplies a fresh head each round.
  await queryLong(pool, 'TRUNCATE rollup_apr_state');
  const readPool = new Pool({
    connectionString: DATABASE_URL,
    max: READERS + 2,
    statement_timeout: 5000,
    connectionTimeoutMillis: 1000,
    options: '-c default_transaction_read_only=on',
  });

  const raiseAssets = new Map(
    (config.treasuryWhitelist[CHAIN] ?? []).map((asset) => [asset.symbol, asset.address]),
  );
  const structurePage = await loadStructurePage(pool, STRUCTURE_VERSES, raiseAssets);
  if (structurePage.length === 0)
    throw new Error('structure page is empty; seed the bench database first');

  const { rows: genesisRow } = await pool.query(
    `SELECT DISTINCT verse_id::text AS verse_id
     FROM verse_metrics
     WHERE chain_id = $1 AND stage = 'genesis' AND verse_id <= $2
     ORDER BY verse_id
     LIMIT $3`,
    [CHAIN, CANDIDATES, Math.max(CHECK_SAMPLE, 50000)],
  );
  const genesisIds = genesisRow.map((row) => row.verse_id);
  if (genesisIds.length === 0) throw new Error('no genesis verses in the candidate range');

  const candidates = Array.from({ length: CANDIDATES }, (_, index) => BigInt(index + 1));
  let bucketTick = 0n;
  const priceReader = {
    async fetchHourBuckets(chainId) {
      if (chainId !== CHAIN) return [];
      const hourStart = (BigInt(Math.floor(Date.now() / 1000)) / 3600n) * 3600n;
      return candidates.map((verseId) => ({
        verseId,
        chainId: CHAIN,
        hourStart,
        volumeUAsset: bucketTick,
      }));
    },
    async fetchMainPools() {
      return new Map();
    },
  };
  const scopedPriceReader = {
    async fetchHourBuckets() {
      return [];
    },
    async fetchMainPools() {
      return new Map();
    },
  };
  // The rollup's volume is a local sum; its bucket/vault reads are faked empty
  // (the local table is filled by the price lane's ingestion). The fake vault
  // reader reports a fresh indexed head so the APR path succeeds: an absent
  // head would accumulate the lane's failure streak and fail later rounds.
  const rollupNow = () => BigInt(Math.floor(Date.now() / 1000));
  const rollupReader = {
    async fetchHourBuckets() {
      return [];
    },
    async fetchVaultsChangedPage() {
      return { rows: [], headTimestamp: rollupNow(), hasIndexingErrors: false };
    },
    async fetchVaultsPage() {
      return { rows: [], headTimestamp: rollupNow(), hasIndexingErrors: false };
    },
    async fetchVerseIdsByVault() {
      return new Map();
    },
  };

  const lastActivityAt = BigInt(Math.floor(Date.now() / 1000));
  const structureVerses = structurePage.map((verse) => toGraphVerse(verse, lastActivityAt));
  const structureByVerse = new Map(structureVerses.map((verse) => [String(verse.verseId), verse]));
  const structureReader = {
    async *fetchChangedVerses() {
      yield { verses: structureVerses, headBlock: 1n };
    },
    async fetchVersesByIds(_chainId, verseIds) {
      return {
        verses: verseIds
          .map((verseId) => structureByVerse.get(verseId.toString()))
          .filter((verse) => verse !== undefined),
        headBlock: 1n,
      };
    },
  };
  const ports = {
    async readThresholds() {
      return new Map();
    },
    async readTotalSupplies(_chainId, verseIds) {
      return new Map(verseIds.map((id) => [id.toString(), 10n ** 24n]));
    },
    async readUAssetDecimals() {
      return new Map();
    },
  };

  const dirty = createDirtyStore(pool);
  const watermark = createWatermarkStore(pool);
  const basePacer = createSharedWritePacer(RATE);
  let billedRows = 0;
  const pacer = {
    async pace(rows, signal) {
      if (Number.isFinite(rows) && rows > 0) billedRows += rows;
      await basePacer.pace(rows, signal);
    },
  };

  const startedAt = performance.now();
  let stopAt = startedAt + DURATION_SEC * 1000;
  const running = () => performance.now() < stopAt;

  const result = {
    price: { rounds: 0, scanned: 0, written: 0, staleKept: 0, errors: 0 },
    structure: { rounds: 0, scanned: 0, written: 0, notReady: 0, errors: 0 },
    recompute: { started: 0, written: 0, stale: 0, errors: 0, latencies: [] },
    reconcile: { updates: 0, errors: 0 },
    rollup: { rounds: 0, scanned: 0, written: 0, upsertedBuckets: 0, errors: 0 },
    longScans: { runs: 0, errors: 0, latencies: [] },
  };

  const priceLoop = (async () => {
    while (running()) {
      try {
        bucketTick += 1n;
        const one = await runPriceLane({
          pool,
          config,
          reader: priceReader,
          dirty,
          logger,
          pacer,
          writeBatchSize: WRITE_BATCH_VERSES,
          drainBudgetMs: 300_000,
        });
        result.price.rounds += 1;
        result.price.scanned += one.scanned;
        result.price.written += one.written;
        result.price.staleKept += one.staleKept;
      } catch {
        result.price.errors += 1;
        await sleep(100);
      }
    }
  })();

  const structureLoop = (async () => {
    while (running()) {
      const roundStart = performance.now();
      try {
        const one = await runStructureLane({
          pool,
          config,
          chains: [CHAIN],
          reader: structureReader,
          watermark,
          dirty,
          ports,
          logger,
          writeRate: RATE,
          drainBudgetMs: 60_000,
          applyThresholdChanges: false,
        });
        result.structure.rounds += 1;
        result.structure.scanned += one.scanned;
        result.structure.written += one.written;
        result.structure.notReady += one.notReady?.length ?? 0;
      } catch {
        result.structure.errors += 1;
      }
      const wait = STRUCTURE_INTERVAL_MS - (performance.now() - roundStart);
      if (wait > 0 && running()) await sleep(wait);
    }
  })();

  const recomputeLoop = (async () => {
    const inFlight = new Set();
    let index = 0;
    while (running()) {
      const verseId = BigInt(genesisIds[index % genesisIds.length]);
      index += 1;
      result.recompute.started += 1;
      let task;
      task = (async () => {
        const began = performance.now();
        try {
          const one = await runPriceLane({
            pool,
            config,
            reader: scopedPriceReader,
            dirty: scopedDirtyStore(dirty, CHAIN, verseId),
            logger,
            pacer,
            ingestHourBuckets: false,
          });
          if (one.written === 1) result.recompute.written += 1;
          else result.recompute.stale += 1;
        } catch {
          result.recompute.errors += 1;
        } finally {
          result.recompute.latencies.push(performance.now() - began);
          inFlight.delete(task);
        }
      })();
      inFlight.add(task);
      if (inFlight.size >= 20) await Promise.race(inFlight);
      await sleep(1000 / RECOMPUTE_PER_SEC);
    }
    await Promise.allSettled([...inFlight]);
  })();

  const reconcileLoop = (async () => {
    let index = 0;
    while (running()) {
      const verseId = genesisIds[index % genesisIds.length];
      index += 1;
      try {
        const updated = await pool.query(RECONCILE_SQL, [CHAIN, verseId, '0', 5]);
        result.reconcile.updates += updated.rowCount ?? 0;
        await pacer.pace(updated.rowCount ?? 0);
      } catch {
        result.reconcile.errors += 1;
      }
      await sleep(1000 / RECONCILE_PER_SEC);
    }
  })();

  const rollupLoop = (async () => {
    while (running()) {
      const roundStart = performance.now();
      try {
        const one = await runRollupLane({
          pool,
          config,
          reader: rollupReader,
          logger,
        });
        result.rollup.rounds += 1;
        result.rollup.scanned += one.scanned;
        result.rollup.written += one.written;
        result.rollup.upsertedBuckets += one.upsertedBuckets;
      } catch {
        result.rollup.errors += 1;
      }
      const wait = ROLLUP_INTERVAL_MS - (performance.now() - roundStart);
      if (wait > 0 && running()) await sleep(wait);
    }
  })();

  const longScanLoop = (async () => {
    // Let the first rounds start before occupying clients.
    await sleep(5000);
    while (running()) {
      const scans = [];
      for (let i = 0; i < LONG_SCANS; i += 1) {
        result.longScans.runs += 1;
        const began = performance.now();
        scans.push(
          pool
            .query(`SELECT pg_sleep(${LONG_SCAN_HOLD_MS / 1000})`)
            .then(() => {
              result.longScans.latencies.push(performance.now() - began);
            })
            .catch(() => {
              result.longScans.errors += 1;
            }),
        );
      }
      await Promise.all(scans);
      if (running()) await sleep(LONG_SCAN_INTERVAL_MS);
    }
  })();

  const readLatencies = [];
  const readErrors = { count: 0 };
  let readDone = false;
  const readLoops = Array.from({ length: READERS }, () =>
    (async () => {
      while (!readDone) {
        const began = performance.now();
        try {
          await readPool.query(RANK_SQL);
          readLatencies.push(performance.now() - began);
        } catch {
          readErrors.count += 1;
        }
        await sleep(10);
      }
    })(),
  );

  const onSignal = () => {
    stopAt = performance.now();
  };
  process.on('SIGINT', onSignal);
  process.on('SIGTERM', onSignal);

  await Promise.all([
    priceLoop,
    structureLoop,
    recomputeLoop,
    reconcileLoop,
    rollupLoop,
    longScanLoop,
  ]);
  readDone = true;
  await Promise.all(readLoops);
  const workloadElapsed = (performance.now() - startedAt) / 1000;

  const consistency = await checkConsistency(pool, genesisIds.slice(0, CHECK_SAMPLE));
  // The structure lane bills two row versions per written verse: the
  // verse_metrics upsert and the verse_totals upsert.
  const structureBilled = result.structure.written * 2;
  const rollupBilled = result.rollup.upsertedBuckets + result.rollup.written;
  const totalBilled = billedRows + structureBilled + rollupBilled;

  const report = {
    rate: RATE,
    candidates: CANDIDATES,
    durationSec: DURATION_SEC,
    elapsedSec: Number(workloadElapsed.toFixed(2)),
    poolMax: POOL_MAX,
    readers: READERS,
    structure: {
      versesPerRound: STRUCTURE_VERSES,
      intervalMs: STRUCTURE_INTERVAL_MS,
      rounds: result.structure.rounds,
      scanned: result.structure.scanned,
      written: result.structure.written,
      notReady: result.structure.notReady,
      errors: result.structure.errors,
    },
    recompute: {
      perSec: RECOMPUTE_PER_SEC,
      started: result.recompute.started,
      written: result.recompute.written,
      stale: result.recompute.stale,
      errors: result.recompute.errors,
      latencyMs: quantiles(result.recompute.latencies),
    },
    reconcile: {
      perSec: RECONCILE_PER_SEC,
      updates: result.reconcile.updates,
      errors: result.reconcile.errors,
    },
    rollup: {
      intervalMs: ROLLUP_INTERVAL_MS,
      rounds: result.rollup.rounds,
      scanned: result.rollup.scanned,
      written: result.rollup.written,
      upsertedBuckets: result.rollup.upsertedBuckets,
      errors: result.rollup.errors,
    },
    longScans: {
      count: LONG_SCANS,
      holdMs: LONG_SCAN_HOLD_MS,
      intervalMs: LONG_SCAN_INTERVAL_MS,
      runs: result.longScans.runs,
      errors: result.longScans.errors,
      latencyMs: quantiles(result.longScans.latencies),
    },
    price: {
      rounds: result.price.rounds,
      scanned: result.price.scanned,
      written: result.price.written,
      staleKept: result.price.staleKept,
      errors: result.price.errors,
    },
    billedRows,
    structureBilledRows: structureBilled,
    rollupBilledRows: rollupBilled,
    rowVersionsPerSec: Number((totalBilled / workloadElapsed).toFixed(1)),
    read: { ...quantiles(readLatencies), errors: readErrors.count },
    log: {
      warn: logCounts.warn,
      error: logCounts.error,
      messages: Object.fromEntries(logCounts.messages),
    },
    consistency,
  };

  console.log(JSON.stringify(report, null, 2));
  if (consistency.mismatches > 0) process.exitCode = 1;

  process.removeListener('SIGINT', onSignal);
  process.removeListener('SIGTERM', onSignal);
  await Promise.all([pool.end(), readPool.end()]);
  await new Promise((resolve) => stub.close(() => resolve()));
}

await main();

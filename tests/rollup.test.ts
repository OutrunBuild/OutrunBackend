// Rollup lane contract: real Postgres tables behind fake Graph HTTP ports
// (node:http on 127.0.0.1) serving the three rollup documents — hour volume
// buckets, the verse→yield-vault map, and the daily vault rate samples. The
// clock is injected so the 25-hour retention window and the 7-day APR window
// can be advanced without waiting. Numeric values round-trip as strings ->
// BigInt; nothing on the money path touches Number.
import { createServer, type Server } from 'node:http';
import { fileURLToPath } from 'node:url';

import { pino } from 'pino';
import { Pool } from 'pg';
import { runner } from 'node-pg-migrate';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import { loadConfig } from '../src/config.ts';
import {
  createRollupGraphReader,
  runRollupLane,
  type RollupLaneDeps,
  type RollupLaneResult,
} from '../src/lanes/rollup.ts';

const CHAIN_A = 421614;
const CHAIN_B = 84532;
const CHAIN_C = 11155111;
const NOW = 1_760_000_000n; // arbitrary fixed epoch, deliberately not hour-aligned
const HOUR = 3600n;
const DAY = 86400n;
const E18 = 10n ** 18n;
const silentLogger = pino({ enabled: false });

const VAULT_1 = '0x00000000000000000000000000000000000000a1';
const VAULT_2 = '0x00000000000000000000000000000000000000a2';
const VAULT_3 = '0x00000000000000000000000000000000000000a3';
const VAULT_4 = '0x00000000000000000000000000000000000000a4';

// ---------------------------------------------------------------------------
// Fake Graph port (one per chain): hour keyset, vaulted verses, rate-day keyset
// ---------------------------------------------------------------------------

type FakeHour = {
  id: string;
  chainId: number;
  verseId: string;
  hourStart: string;
  volumeUAsset: string;
};

type FakeVaultedVerse = { id: string; chainId: number; verseId: string; yieldVault: string };

type FakeRateDay = { id: string; chainId: number; vault: string; day: string; rate: string };

type RecordedRequest = { query: string; variables: Record<string, unknown> };

function page<T extends { id: string }>(rows: T[], variables: Record<string, unknown>, keep: (row: T) => boolean): T[] {
  const afterId = String(variables.afterId ?? '');
  const first = Number(variables.first);
  return rows
    .filter((row) => keep(row) && row.id > afterId)
    .sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0))
    .slice(0, first);
}

class FakeRollupGraph {
  readonly url: string;
  readonly requests: RecordedRequest[] = [];
  hours: FakeHour[] = [];
  vaultedVerses: FakeVaultedVerse[] = [];
  rateDays: FakeRateDay[] = [];

  private readonly server: Server;

  private constructor(server: Server, url: string) {
    this.server = server;
    this.url = url;
  }

  static async start(): Promise<FakeRollupGraph> {
    let graph: FakeRollupGraph | undefined;
    const server: Server = createServer((req, res) => {
      const target = graph;
      if (target === undefined) {
        res.statusCode = 500;
        res.end('{}');
        return;
      }
      const chunks: Buffer[] = [];
      req.on('data', (chunk: Buffer) => chunks.push(chunk));
      req.on('end', () => {
        const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as {
          query: string;
          variables?: Record<string, unknown>;
        };
        const variables = body.variables ?? {};
        target.requests.push({ query: body.query, variables });
        res.setHeader('content-type', 'application/json');
        res.end(JSON.stringify(target.respond(variables, body.query)));
      });
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const address = server.address();
    if (address === null || typeof address === 'string') {
      throw new Error('fake rollup graph did not return an ephemeral port');
    }
    graph = new FakeRollupGraph(server, `http://127.0.0.1:${address.port}/graphql`);
    return graph;
  }

  private respond(variables: Record<string, unknown>, query: string): unknown {
    if (query.includes('verseHourDatas')) {
      const since = BigInt(String(variables.since));
      return {
        data: {
          verseHourDatas: page(this.hours, variables, (row) => BigInt(row.hourStart) >= since),
        },
      };
    }
    if (query.includes('vaultRateDays')) {
      const since = BigInt(String(variables.sinceDay));
      return {
        data: {
          vaultRateDays: page(this.rateDays, variables, (row) => BigInt(row.day) >= since),
        },
      };
    }
    if (query.includes('yieldVault_not')) {
      return { data: { verses: page(this.vaultedVerses, variables, () => true) } };
    }
    return { errors: [{ message: `fake rollup graph: unexpected query ${query}` }] };
  }

  async close(): Promise<void> {
    await new Promise<void>((resolve, reject) =>
      this.server.close((error) => (error === undefined ? resolve() : reject(error))),
    );
  }
}

// ---------------------------------------------------------------------------
// World assembly: migrations, lane deps, clock, row readers
// ---------------------------------------------------------------------------

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

type Clock = { now: bigint };

type World = {
  pool: Pool;
  graphA: FakeRollupGraph;
  graphB: FakeRollupGraph;
  graphC: FakeRollupGraph;
  clock: Clock;
  deps: RollupLaneDeps;
  run: () => Promise<RollupLaneResult>;
};

const openServers: Array<{ close: () => Promise<void> }> = [];

async function setupWorld(startAt: bigint = NOW): Promise<World> {
  const graphA = await FakeRollupGraph.start();
  const graphB = await FakeRollupGraph.start();
  const graphC = await FakeRollupGraph.start();
  openServers.push(graphA, graphB, graphC);

  const pool = new Pool({ connectionString: databaseUrl });
  const config = loadConfig({
    DATABASE_URL: databaseUrl,
    RECOMPUTE_TOKEN: 'test-token',
    SUBGRAPH_URL_421614: graphA.url,
    SUBGRAPH_URL_84532: graphB.url,
    SUBGRAPH_URL_11155111: graphC.url,
  });
  const clock: Clock = { now: startAt };
  const deps: RollupLaneDeps = {
    pool,
    config,
    reader: createRollupGraphReader(config),
    logger: silentLogger,
    writeRate: 100_000, // keep tests fast; pacing has its own lane
    clock: () => clock.now,
  };
  return { pool, graphA, graphB, graphC, clock, deps, run: () => runRollupLane(deps) };
}

type MetricRow = { volume_uasset_24h: string | null; staking_apr: string | null };

async function metricRow(pool: Pool, verseId: bigint, chainId: number): Promise<MetricRow | undefined> {
  const { rows } = await pool.query<MetricRow>(
    `SELECT t.volume_uasset_24h::text AS volume_uasset_24h, t.staking_apr::text AS staking_apr
     FROM verse_metrics m
     JOIN verse_totals t ON t.verse_id = m.verse_id
     WHERE m.verse_id = $1::numeric AND m.chain_id = $2`,
    [verseId.toString(), chainId],
  );
  return rows[0];
}

async function seedVerse(
  pool: Pool,
  p: {
    verseId: bigint;
    chainId: number;
    landed: number[];
    volume?: string | null;
    apr?: string | null;
  },
): Promise<void> {
  await pool.query(
    `INSERT INTO verse_metrics (verse_id, chain_id, stage)
     VALUES ($1::numeric, $2, 'locked')`,
    [p.verseId.toString(), p.chainId],
  );
  await pool.query(
    `INSERT INTO verse_totals (
       verse_id, raise_asset, flash_genesis, landed_chain_ids, volume_uasset_24h, staking_apr)
     VALUES ($1::numeric, 'UUSD', false, $2::int[], $3::numeric, $4::numeric)
     ON CONFLICT (verse_id) DO UPDATE SET
       landed_chain_ids = (
         SELECT ARRAY(SELECT DISTINCT u FROM unnest(verse_totals.landed_chain_ids || EXCLUDED.landed_chain_ids) AS u ORDER BY u)
       ),
       volume_uasset_24h = COALESCE(EXCLUDED.volume_uasset_24h, verse_totals.volume_uasset_24h),
       staking_apr = COALESCE(EXCLUDED.staking_apr, verse_totals.staking_apr)`,
    [p.verseId.toString(), p.landed, p.volume ?? null, p.apr ?? null],
  );
}

function bucket(chainId: number, verseId: bigint, hourStart: bigint, volume: bigint): FakeHour {
  return {
    id: `${chainId}-${verseId.toString()}-${hourStart.toString()}`,
    chainId,
    verseId: verseId.toString(),
    hourStart: hourStart.toString(),
    volumeUAsset: volume.toString(),
  };
}

function vaulted(chainId: number, verseId: bigint, vault: string): FakeVaultedVerse {
  return {
    id: `${chainId}-${verseId.toString()}`,
    chainId,
    verseId: verseId.toString(),
    yieldVault: vault,
  };
}

function rateDay(chainId: number, vault: string, day: bigint, rate: bigint): FakeRateDay {
  return {
    id: `${chainId}-${vault}-${day.toString()}`,
    chainId,
    vault,
    day: day.toString(),
    rate: rate.toString(),
  };
}

async function seedBucket(
  pool: Pool,
  p: { verseId: bigint; chainId: number; hourStart: bigint; volume: bigint },
): Promise<void> {
  await pool.query(
    `INSERT INTO verse_volume_hour (verse_id, chain_id, hour_start, volume_uasset)
     VALUES ($1::numeric, $2, TIMESTAMPTZ 'epoch' + $3::bigint * INTERVAL '1 second', $4::numeric)`,
    [p.verseId.toString(), p.chainId, p.hourStart.toString(), p.volume.toString()],
  );
}

async function bucketHours(pool: Pool): Promise<string[]> {
  const { rows } = await pool.query<{ hour_start: string }>(
    `SELECT EXTRACT(EPOCH FROM hour_start)::bigint::text AS hour_start
     FROM verse_volume_hour ORDER BY hour_start`,
  );
  return rows.map((row) => row.hour_start);
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe('rollup lane', () => {
  let pool: Pool;

  beforeAll(async () => {
    if (!databaseUrl) return;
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
    if (!databaseUrl) return;
    await pool.query('TRUNCATE verse_metrics, verse_totals, verse_volume_hour, sync_state, threshold_state, dirty, service_heartbeat');
  });

  afterAll(async () => {
    if (!databaseUrl) return;
    await pool.end();
  });

  it('upserts hourly buckets, writes the verse-wide 25-bucket sum to every landed row, and replays idempotently', async () => {
    const world = await setupWorld();
    const hourStart = (NOW / HOUR) * HOUR;
    try {
      await seedVerse(pool, { verseId: 7n, chainId: CHAIN_A, landed: [CHAIN_A, CHAIN_B, CHAIN_C] });
      await seedVerse(pool, { verseId: 7n, chainId: CHAIN_B, landed: [CHAIN_A, CHAIN_B, CHAIN_C] });
      await seedVerse(pool, { verseId: 7n, chainId: CHAIN_C, landed: [CHAIN_A, CHAIN_B, CHAIN_C] });
      world.graphA.hours.push(
        bucket(CHAIN_A, 7n, hourStart - 2n * HOUR, 5n * E18),
        bucket(CHAIN_A, 7n, hourStart - 1n * HOUR, 3n * E18),
        bucket(CHAIN_A, 7n, hourStart - 30n * HOUR, 99n * E18), // outside the 25h Graph read
      );
      world.graphB.hours.push(bucket(CHAIN_B, 7n, hourStart - 3n * HOUR, 4n * E18));

      const first = await world.run();
      expect(first).toMatchObject({ scanned: 1, written: 1, deletedBuckets: 0 });
      // Verse-wide, cross-chain uAsset sum written to all landed rows.
      const expected = (12n * E18).toString();
      for (const chainId of [CHAIN_A, CHAIN_B, CHAIN_C]) {
        expect(await metricRow(pool, 7n, chainId)).toEqual({
          volume_uasset_24h: expected,
          staking_apr: null,
        });
      }
      expect(await bucketHours(pool)).toEqual(
        [
          hourStart - 3n * HOUR,
          hourStart - 2n * HOUR,
          hourStart - 1n * HOUR,
        ].map((sec) => sec.toString()),
      );

      const replay = await world.run();
      // Unchanged values write no row versions (IS DISTINCT FROM guard):
      // scanned still counts the candidate, but nothing is rewritten.
      expect(replay).toMatchObject({ scanned: 1, written: 0, deletedBuckets: 0 });
      expect(await bucketHours(pool)).toHaveLength(3); // same buckets, no duplicates
      expect((await metricRow(pool, 7n, CHAIN_A))?.volume_uasset_24h).toBe(expected);

      // A bucket older than the retention cutoff is pruned, in-window buckets survive.
      await seedBucket(pool, { verseId: 7n, chainId: CHAIN_A, hourStart: NOW - 30n * HOUR, volume: 1n * E18 });
      const pruned = await world.run();
      expect(pruned.deletedBuckets).toBe(1);
      expect(await bucketHours(pool)).toHaveLength(3);
      expect((await metricRow(pool, 7n, CHAIN_A))?.volume_uasset_24h).toBe(expected);
    } finally {
      await world.pool.end();
    }
  });

  it('decays the 24h volume to zero after 25 frozen hours, before pruning the stale bucket', async () => {
    const world = await setupWorld();
    const hourStart = (NOW / HOUR) * HOUR;
    try {
      await seedVerse(pool, { verseId: 9n, chainId: CHAIN_A, landed: [CHAIN_A] });
      world.graphA.hours.push(bucket(CHAIN_A, 9n, hourStart - HOUR, 7n * E18));

      await world.run();
      expect((await metricRow(pool, 9n, CHAIN_A))?.volume_uasset_24h).toBe((7n * E18).toString());

      // No new events; the lane's clock advances 25 hours.
      world.clock.now = NOW + 25n * HOUR;
      const result = await world.run();
      expect(result).toMatchObject({ scanned: 1, written: 1, deletedBuckets: 1 });
      expect(await metricRow(pool, 9n, CHAIN_A)).toEqual({
        volume_uasset_24h: '0',
        staking_apr: null,
      });
      expect(await bucketHours(pool)).toEqual([]);
    } finally {
      await world.pool.end();
    }
  });

  it('writes APR for every landed row with the three states: young sample null, flat window 0, computed ratio', async () => {
    const world = await setupWorld();
    const currentDay = NOW / DAY;
    try {
      await seedVerse(pool, { verseId: 11n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await seedVerse(pool, { verseId: 12n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await seedVerse(pool, { verseId: 13n, chainId: CHAIN_A, landed: [CHAIN_A, CHAIN_B] });
      await seedVerse(pool, { verseId: 13n, chainId: CHAIN_B, landed: [CHAIN_A, CHAIN_B] });
      await seedVerse(pool, { verseId: 14n, chainId: CHAIN_A, landed: [CHAIN_A], apr: '1.500000' });

      world.graphA.vaultedVerses.push(
        vaulted(CHAIN_A, 11n, VAULT_1),
        vaulted(CHAIN_A, 12n, VAULT_2),
        vaulted(CHAIN_A, 13n, VAULT_3),
        vaulted(CHAIN_A, 14n, VAULT_4),
      );
      // Verse 11: only a 3-day-old sample — the 7-day window start is unavailable.
      world.graphA.rateDays.push(rateDay(CHAIN_A, VAULT_1, currentDay - 3n, 1_050n * 10n ** 15n));
      // Verse 12: samples 7 days apart but the rate never moved — a real zero.
      world.graphA.rateDays.push(
        rateDay(CHAIN_A, VAULT_2, currentDay - 7n, 1_050n * 10n ** 15n),
        rateDay(CHAIN_A, VAULT_2, currentDay, 1_050n * 10n ** 15n),
      );
      // Verse 13: +5% over 7 days -> 0.05 x 365 / 7 = 2.607142 (ratio, 6dp).
      world.graphA.rateDays.push(
        rateDay(CHAIN_A, VAULT_3, currentDay - 7n, E18),
        rateDay(CHAIN_A, VAULT_3, currentDay, 1_050n * 10n ** 15n),
      );
      // Verse 14 has no samples in the read window; its stale non-zero APR decays to 0.

      const result = await world.run();
      // Verse 11's APR stays NULL (young window): no row version is written.
      expect(result).toMatchObject({ scanned: 4, written: 3 });
      expect((await metricRow(pool, 11n, CHAIN_A))?.staking_apr).toBeNull();
      expect((await metricRow(pool, 12n, CHAIN_A))?.staking_apr).toBe('0.000000');
      expect((await metricRow(pool, 13n, CHAIN_A))?.staking_apr).toBe('2.607142');
      expect((await metricRow(pool, 13n, CHAIN_B))?.staking_apr).toBe('2.607142');
      // Two landed rows share one verse-level APR row.
      const { rows: totalsRows } = await pool.query<{ count: string }>(
        `SELECT count(*)::text AS count FROM verse_totals WHERE verse_id = '13'`,
      );
      expect(totalsRows[0]?.count).toBe('1');
      expect((await metricRow(pool, 14n, CHAIN_A))?.staking_apr).toBe('0.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('recomputes and commits before pruning: stale buckets exist at the commit point, then disappear', async () => {
    const world = await setupWorld();
    const hourStart = (NOW / HOUR) * HOUR;
    try {
      await seedVerse(pool, { verseId: 21n, chainId: CHAIN_A, landed: [CHAIN_A] });
      world.graphA.hours.push(bucket(CHAIN_A, 21n, hourStart - 2n * HOUR, 2n * E18));
      await seedBucket(pool, { verseId: 21n, chainId: CHAIN_A, hourStart: NOW - 30n * HOUR, volume: 9n * E18 });

      const observations: Array<{ volume: string | null; staleBuckets: number }> = [];
      world.deps.hooks = {
        beforePrune: async () => {
          const check = new Pool({ connectionString: databaseUrl });
          try {
            const metric = await metricRow(check, 21n, CHAIN_A);
            const { rows } = await check.query<{ count: string }>(
              `SELECT COUNT(*)::text AS count FROM verse_volume_hour
               WHERE hour_start = TIMESTAMPTZ 'epoch' + $1::bigint * INTERVAL '1 second'`,
              [(NOW - 30n * HOUR).toString()],
            );
            observations.push({
              volume: metric?.volume_uasset_24h ?? null,
              staleBuckets: Number(rows[0]!.count),
            });
          } finally {
            await check.end();
          }
        },
      };

      const result = await world.run();
      expect(observations).toEqual([{ volume: (2n * E18).toString(), staleBuckets: 1 }]);
      expect(result.deletedBuckets).toBe(1);
      expect(await bucketHours(pool)).toEqual([(hourStart - 2n * HOUR).toString()]);
    } finally {
      await world.pool.end();
    }
  });
});

afterEach(async () => {
  await Promise.all(openServers.splice(0).map((server) => server.close()));
});

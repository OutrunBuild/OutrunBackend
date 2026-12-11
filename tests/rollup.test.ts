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
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';

import { loadConfig } from '../src/config.ts';
import {
  createRollupGraphReader,
  runRollupLane,
  type RollupGraphReader,
  type RollupLaneDeps,
  type RollupLaneResult,
} from '../src/lanes/rollup.ts';
import type { Pacer } from '../src/pacing.ts';

const CHAIN_A = 421614;
const CHAIN_B = 84532;
const CHAIN_C = 11155111;
const NOW = 1_760_000_000n; // arbitrary fixed epoch, deliberately not hour-aligned
const MINUTE = 60n;
const HOUR = 3600n;
const DAY = 86400n;
const E18 = 10n ** 18n;
const silentLogger = pino({ enabled: false });

const VAULT_1 = '0x00000000000000000000000000000000000000a1';
const VAULT_2 = '0x00000000000000000000000000000000000000a2';
const VAULT_3 = '0x00000000000000000000000000000000000000a3';
const VAULT_4 = '0x00000000000000000000000000000000000000a4';

// ---------------------------------------------------------------------------
// Fake Graph port (one per chain): hour keyset, vault keyset, verse-by-vault map
// ---------------------------------------------------------------------------

type FakeHour = {
  id: string;
  chainId: number;
  verseId: string;
  hourStart: string;
  volumeUAsset: string;
};

type FakeVaultedVerse = { id: string; chainId: number; verseId: string; yieldVault: string };

type FakeVault = {
  id: string;
  chainId: number;
  vault: string;
  deployedAt: string;
  lastRate: string;
  lastRateAt: string;
  startRate7d: string;
};

type RecordedRequest = { query: string; variables: Record<string, unknown> };

function page<T extends { id: string }>(
  rows: T[],
  variables: Record<string, unknown>,
  keep: (row: T) => boolean,
): T[] {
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
  vaults: FakeVault[] = [];
  failVaultReads = false;
  failVerseMap = false;
  /** Simulate a subgraph that reports indexing errors in `_meta`. */
  hasIndexingErrors = false;
  /**
   * Latest indexed block time; rows newer than this are not visible yet (the
   * whole row is hidden, which is a simplification of an unindexed accrual).
   * null = the response carries no `_meta` head.
   */
  headTimestamp: bigint | null = NOW + 3_650n * DAY;
  /** Wire the head as a BigInt string, as a self-hosted indexer may. */
  headTimestampAsString = false;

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
    if (query.includes('vaults(')) {
      if (this.failVaultReads) {
        return { errors: [{ message: 'fake rollup graph: vault read failed' }] };
      }
      const since = variables.since === undefined ? null : BigInt(String(variables.since));
      const head = this.headTimestamp;
      return {
        data: {
          vaults: page(
            this.vaults,
            variables,
            (row) =>
              (head === null || BigInt(row.lastRateAt) <= head) &&
              (since === null || BigInt(row.lastRateAt) >= since),
          ),
          ...(head === null
            ? {}
            : {
                _meta: {
                  block: {
                    timestamp: this.headTimestampAsString ? head.toString() : Number(head),
                  },
                  hasIndexingErrors: this.hasIndexingErrors,
                },
              }),
        },
      };
    }
    if (query.includes('yieldVault_in')) {
      if (this.failVerseMap) {
        return { errors: [{ message: 'fake rollup graph: verse map read failed' }] };
      }
      const wanted = new Set(
        ((variables.vaults as string[] | undefined) ?? []).map((vault) => vault.toLowerCase()),
      );
      return {
        data: {
          verses: this.vaultedVerses.filter((row) => wanted.has(row.yieldVault.toLowerCase())),
        },
      };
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

async function metricRow(
  pool: Pool,
  verseId: bigint,
  chainId: number,
): Promise<MetricRow | undefined> {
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

function vaultRow(p: {
  chainId: number;
  vault: string;
  deployedAt: bigint;
  lastRateAt: bigint;
  lastRate?: bigint;
  startRate7d?: bigint;
}): FakeVault {
  return {
    id: `${p.chainId}-${p.vault.toLowerCase()}`,
    chainId: p.chainId,
    vault: p.vault.toLowerCase(),
    deployedAt: p.deployedAt.toString(),
    lastRate: (p.lastRate ?? 1_050n * 10n ** 15n).toString(),
    lastRateAt: p.lastRateAt.toString(),
    startRate7d: (p.startRate7d ?? E18).toString(),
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

describe.skipIf(!databaseUrl)('rollup lane', () => {
  let pool: Pool;

  beforeAll(async () => {
    pool = new Pool({ connectionString: databaseUrl });
    await runner({
      databaseUrl,
      dir: fileURLToPath(new URL('../migrations', import.meta.url)),
      direction: 'up',
      migrationsTable: 'pgmigrations',
      advisoryLockMode: 'wait',
      log: () => {},
    });
  });

  beforeEach(async () => {
    await pool.query(
      `TRUNCATE verse_metrics, verse_totals, verse_volume_hour, hour_bucket_state, sync_state, threshold_state,
                dirty, service_heartbeat, rollup_apr_state`,
    );
  });

  afterAll(async () => {
    await pool.end();
  });

  it('reads no bucket history when the local window is already covered', async () => {
    const hourStart = (NOW / HOUR) * HOUR;
    const world = await setupWorld(hourStart + 1800n);
    try {
      await seedVerse(pool, { verseId: 7n, chainId: CHAIN_A, landed: [CHAIN_A] });
      // A bucket the read would have found proves the Graph path was skipped.
      world.graphA.hours.push(bucket(CHAIN_A, 7n, hourStart - 2n * HOUR, 5n * E18));
      // The local table covers the full 24h sum window and the last completed
      // hour, which is exactly the rollup's fill trigger.
      for (const [hourOffset, volume] of [
        [-24n, 2n],
        [-1n, 3n],
      ] as const) {
        await pool.query(
          `INSERT INTO verse_volume_hour (verse_id, chain_id, hour_start, volume_uasset)
           VALUES ('7', $1, TIMESTAMPTZ 'epoch' + $2::bigint * INTERVAL '1 second', $3::numeric)`,
          [CHAIN_A, (hourStart + hourOffset * HOUR).toString(), (volume * E18).toString()],
        );
      }
      // The price lane's window read advances the ingestion cursor through the
      // last completed hour; that cursor, not the row span, is the fill trigger.
      await pool.query(
        `INSERT INTO hour_bucket_state (chain_id, through_hour) VALUES ($1, $2::bigint)`,
        [CHAIN_A, (hourStart - HOUR).toString()],
      );

      const result = await world.run();

      expect(
        world.graphA.requests.some((request) => request.query.includes('verseHourDatas')),
      ).toBe(false);
      expect(result.upsertedBuckets).toBe(0);
      expect((await metricRow(pool, 7n, CHAIN_A))?.volume_uasset_24h).toBe((5n * E18).toString());
    } finally {
      await world.pool.end();
    }
  });

  it('does not refill just because a quiet hour produced no bucket rows', async () => {
    const hourStart = (NOW / HOUR) * HOUR;
    const world = await setupWorld(hourStart + 1800n);
    try {
      await seedVerse(pool, { verseId: 8n, chainId: CHAIN_A, landed: [CHAIN_A] });
      // No bucket exists for the last completed hour (no trades), but the
      // ingestion cursor proves the hour was read. A row-span check would
      // mistake the lull for missing data and re-read 25h every round.
      await pool.query(
        `INSERT INTO hour_bucket_state (chain_id, through_hour) VALUES ($1, $2::bigint)`,
        [CHAIN_A, (hourStart - HOUR).toString()],
      );

      const result = await world.run();

      expect(
        world.graphA.requests.some((request) => request.query.includes('verseHourDatas')),
      ).toBe(false);
      expect(result.upsertedBuckets).toBe(0);
    } finally {
      await world.pool.end();
    }
  });

  it('aborts the round when the bucket fill hits a database error', async () => {
    const world = await setupWorld();
    const hourStart = (NOW / HOUR) * HOUR;
    try {
      // No cursor, so the fill runs; the bucket makes the upsert execute.
      world.graphA.hours.push(bucket(CHAIN_A, 7n, hourStart - HOUR, 5n * E18));
      const original = world.pool.query.bind(world.pool);
      vi.spyOn(world.pool, 'query').mockImplementation(((text: string, params?: unknown[]) => {
        if (String(text).includes('INSERT INTO verse_volume_hour')) {
          return Promise.reject(
            Object.assign(new Error('canceling statement due to statement timeout'), {
              code: '57014',
            }),
          );
        }
        return original(text as never, params as never);
      }) as typeof world.pool.query);

      // Continuing would sum the gapped table and publish a wrong 24h volume.
      await expect(world.run()).rejects.toThrow('statement timeout');
    } finally {
      await world.pool.end();
    }
  });

  it('upserts hourly buckets, publishes the verse-wide 25-bucket sum, and replays idempotently', async () => {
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
      expect(first).toMatchObject({
        scanned: 1,
        written: 1,
        upsertedBuckets: 3,
        deletedBuckets: 0,
      });
      // The verse-wide, cross-chain uAsset sum: every landed chain's row sees the same value.
      const expected = (12n * E18).toString();
      for (const chainId of [CHAIN_A, CHAIN_B, CHAIN_C]) {
        expect(await metricRow(pool, 7n, chainId)).toEqual({
          volume_uasset_24h: expected,
          staking_apr: null,
        });
      }
      expect(await bucketHours(pool)).toEqual(
        [hourStart - 3n * HOUR, hourStart - 2n * HOUR, hourStart - 1n * HOUR].map((sec) =>
          sec.toString(),
        ),
      );

      const replay = await world.run();
      // Unchanged values write no row versions (IS DISTINCT FROM guard):
      // scanned still counts the candidate, but nothing is rewritten.
      expect(replay).toMatchObject({
        scanned: 1,
        written: 0,
        upsertedBuckets: 0,
        deletedBuckets: 0,
      });
      expect(await bucketHours(pool)).toHaveLength(3); // same buckets, no duplicates
      expect((await metricRow(pool, 7n, CHAIN_A))?.volume_uasset_24h).toBe(expected);

      // A bucket older than the retention cutoff is pruned, in-window buckets survive.
      await seedBucket(pool, {
        verseId: 7n,
        chainId: CHAIN_A,
        hourStart: NOW - 30n * HOUR,
        volume: 1n * E18,
      });
      const pruned = await world.run();
      expect(pruned.deletedBuckets).toBe(1);
      expect(await bucketHours(pool)).toHaveLength(3);
      expect((await metricRow(pool, 7n, CHAIN_A))?.volume_uasset_24h).toBe(expected);
    } finally {
      await world.pool.end();
    }
  });

  it('upserts only the buckets whose value changed since the previous round', async () => {
    const world = await setupWorld();
    const hourStart = (NOW / HOUR) * HOUR;
    try {
      await seedVerse(pool, { verseId: 8n, chainId: CHAIN_A, landed: [CHAIN_A] });
      world.graphA.hours.push(
        bucket(CHAIN_A, 8n, hourStart - 2n * HOUR, 5n * E18),
        bucket(CHAIN_A, 8n, hourStart - 1n * HOUR, 3n * E18),
      );

      const first = await world.run();
      expect(first.upsertedBuckets).toBe(2);

      // One bucket's volume moved: exactly that bucket is rewritten.
      world.graphA.hours[0]!.volumeUAsset = (6n * E18).toString();
      const changed = await world.run();
      expect(changed.upsertedBuckets).toBe(1);
      expect((await metricRow(pool, 8n, CHAIN_A))?.volume_uasset_24h).toBe((9n * E18).toString());

      // A replay with no value change rewrites nothing.
      const steady = await world.run();
      expect(steady.upsertedBuckets).toBe(0);
    } finally {
      await world.pool.end();
    }
  });

  it('aborts the round on an unreachable pool instead of retrying every verse', async () => {
    const world = await setupWorld();
    const hourStart = (NOW / HOUR) * HOUR;
    try {
      for (const verseId of [11n, 12n, 13n]) {
        await seedVerse(world.pool, { verseId, chainId: CHAIN_A, landed: [CHAIN_A] });
        await seedBucket(world.pool, {
          verseId,
          chainId: CHAIN_A,
          hourStart: hourStart - HOUR,
          volume: 5n,
        });
      }
      const original = world.pool.query.bind(world.pool);
      let volumeWrites = 0;
      vi.spyOn(world.pool, 'query').mockImplementation(((text: string, params?: unknown[]) => {
        if (String(text).includes('AS v(verse_id, volume)')) {
          volumeWrites += 1;
          return Promise.reject(
            Object.assign(new Error('Connection terminated unexpectedly'), { code: 'ECONNRESET' }),
          );
        }
        return original(text as never, params as never);
      }) as typeof world.pool.query);

      await expect(world.run()).rejects.toThrow('Connection terminated unexpectedly');
      // The batch is attempted once; no per-verse retries follow it.
      expect(volumeWrites).toBe(1);
    } finally {
      await world.pool.end();
    }
  });

  it('falls back to one-row writes when the batch itself is the failure', async () => {
    const world = await setupWorld();
    const hourStart = (NOW / HOUR) * HOUR;
    try {
      for (const verseId of [11n, 12n, 13n]) {
        await seedVerse(world.pool, { verseId, chainId: CHAIN_A, landed: [CHAIN_A] });
        await seedBucket(world.pool, {
          verseId,
          chainId: CHAIN_A,
          hourStart: hourStart - HOUR,
          volume: 5n,
        });
      }
      const original = world.pool.query.bind(world.pool);
      vi.spyOn(world.pool, 'query').mockImplementation(((text: string, params?: unknown[]) => {
        if (String(text).includes('AS v(verse_id, volume)') && (params?.length ?? 0) > 2) {
          return Promise.reject(
            Object.assign(new Error('invalid input syntax for type numeric'), { code: '22P02' }),
          );
        }
        return original(text as never, params as never);
      }) as typeof world.pool.query);

      const result = await world.run();
      expect(result.written).toBe(3);
      expect((await metricRow(world.pool, 11n, CHAIN_A))?.volume_uasset_24h).toBe('5');
    } finally {
      await world.pool.end();
    }
  });

  it('aborts the round on an unreachable pool during an APR write', async () => {
    const world = await setupWorld();
    try {
      await seedVerse(world.pool, { verseId: 21n, chainId: CHAIN_A, landed: [CHAIN_A] });
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 21n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
        }),
      );
      const original = world.pool.query.bind(world.pool);
      let aprWrites = 0;
      vi.spyOn(world.pool, 'query').mockImplementation(((text: string, params?: unknown[]) => {
        if (String(text).includes('SET staking_apr =')) {
          aprWrites += 1;
          return Promise.reject(
            Object.assign(new Error('Connection terminated unexpectedly'), { code: 'ECONNRESET' }),
          );
        }
        return original(text as never, params as never);
      }) as typeof world.pool.query);

      await expect(world.run()).rejects.toThrow('Connection terminated unexpectedly');
      // The first APR row write aborts the round; the per-vault degrade path
      // would otherwise turn the outage into one failed query per vault.
      expect(aprWrites).toBe(1);
    } finally {
      await world.pool.end();
    }
  });

  it('writes an APR page in 100-row batches instead of one statement per vault', async () => {
    const world = await setupWorld();
    try {
      const vaultCount = 250;
      for (let index = 0; index < vaultCount; index += 1) {
        const verseId = BigInt(1_000 + index);
        const vault = `0x${(index + 1).toString(16).padStart(40, '0')}`;
        await seedVerse(world.pool, { verseId, chainId: CHAIN_A, landed: [CHAIN_A] });
        world.graphA.vaultedVerses.push(vaulted(CHAIN_A, verseId, vault));
        world.graphA.vaults.push(
          vaultRow({
            chainId: CHAIN_A,
            vault,
            deployedAt: NOW - 30n * DAY,
            lastRateAt: NOW,
          }),
        );
      }
      const original = world.pool.query.bind(world.pool);
      let batchStatements = 0;
      let singleStatements = 0;
      vi.spyOn(world.pool, 'query').mockImplementation(((text: string, params?: unknown[]) => {
        const sql = String(text);
        if (sql.includes('SET staking_apr = v.apr')) batchStatements += 1;
        else if (sql.includes('SET staking_apr = $2::numeric')) singleStatements += 1;
        return original(text as never, params as never);
      }) as typeof world.pool.query);

      const result = await world.run();

      expect(result.written).toBe(vaultCount);
      // 250 rows through three statements; no per-vault round trips.
      expect(batchStatements).toBe(3);
      expect(singleStatements).toBe(0);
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

  it('writes APR from the Vault row with the three states: young vault null, flat window 0, computed ratio', async () => {
    const world = await setupWorld();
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
      // Verse 11: deployed 3 days ago — the 7-day window has not opened.
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 3n * DAY,
          lastRateAt: NOW - 3n * DAY,
        }),
      );
      // Verse 12: the rate did not move inside the window — a real zero.
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_2,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: 1_050n * 10n ** 15n,
        }),
      );
      // Verse 13: +5% over 7 days -> 0.05 x 365 / 7 = 2.607142 (ratio, 6dp).
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_3,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        }),
      );
      // Verse 14: the last accrual is older than the whole window — a real zero.
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_4,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW - 10n * DAY,
        }),
      );

      const result = await world.run();
      // Verse 11 records only its accrual anchor (APR stays NULL).
      expect(result).toMatchObject({ scanned: 4, written: 4 });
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
      const { rows: anchors } = await pool.query<{ last_rate_at: string | null }>(
        `SELECT last_rate_at::text AS last_rate_at FROM verse_totals WHERE verse_id = '13'`,
      );
      expect(anchors[0]?.last_rate_at).toBe(NOW.toString());
    } finally {
      await world.pool.end();
    }
  });

  it('reads only vaults whose lastRateAt moved after the first sweep', async () => {
    const world = await setupWorld();
    try {
      await seedVerse(pool, { verseId: 31n, chainId: CHAIN_A, landed: [CHAIN_A] });
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 31n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
        }),
      );
      // 1,500 settled vaults that did not accrue recently: they belong to the
      // first sweep (two Graph pages), not to the hourly change set. A full
      // walk would need two pages here and fail the count below.
      for (let i = 0; i < 1_500; i += 1) {
        const vault = `0x${(i + 1).toString(16).padStart(40, '0')}`;
        world.graphA.vaults.push(
          vaultRow({
            chainId: CHAIN_A,
            vault,
            deployedAt: NOW - 60n * DAY,
            lastRateAt: NOW - 30n * DAY,
          }),
        );
      }

      await world.run(); // first round: the sweep walks every vault once
      for (const graph of [world.graphA, world.graphB, world.graphC]) graph.requests.length = 0;

      world.clock.now = NOW + HOUR;
      const changed = world.graphA.vaults.find((row) => row.vault === VAULT_1.toLowerCase());
      expect(changed).toBeDefined();
      changed!.lastRateAt = (NOW + HOUR).toString();
      changed!.lastRate = (1_100n * 10n ** 15n).toString();

      const result = await world.run();
      const vaultQueries = world.graphA.requests.filter((request) =>
        request.query.includes('vaults('),
      );
      // One page for the single changed vault, not two pages for the settled set.
      expect(vaultQueries).toHaveLength(1);
      // The request must be the watermark-filtered one, not an unconditional walk.
      expect(vaultQueries[0]?.variables.since).not.toBeUndefined();
      expect(
        world.graphA.requests.filter((request) => request.query.includes('yieldVault_in')),
      ).toHaveLength(1);
      // One probe per chain per round is the floor; it does not grow with the
      // 1,500 settled vaults. B/C have nothing changed, so their probe is empty.
      expect(
        world.graphB.requests.filter((request) => request.query.includes('vaults(')),
      ).toHaveLength(1);
      expect(
        world.graphC.requests.filter((request) => request.query.includes('vaults(')),
      ).toHaveLength(1);
      expect(result.scanned).toBe(1);
      // +10% over the 7d window -> 0.10 x 365 / 7 = 5.214285 (truncated, 6dp).
      expect((await metricRow(pool, 31n, CHAIN_A))?.staking_apr).toBe('5.214285');
    } finally {
      await world.pool.end();
    }
  });

  it('caps the changed-vault walk at 50 pages and resumes from the last processed rate', async () => {
    const world = await setupWorld();
    try {
      await seedVerse(pool, { verseId: 81n, chainId: CHAIN_A, landed: [CHAIN_A] });
      const pageSize = 1000;
      const rateBase = NOW - 1_000n;
      const changedRequests: Array<{ chainId: number; afterId: string }> = [];
      const fakeReader: RollupGraphReader = {
        async fetchHourBuckets() {
          return [];
        },
        async fetchVaultsChangedPage(chainId, _sinceSec, afterId) {
          if (chainId !== CHAIN_A) {
            return { rows: [], headTimestamp: NOW, hasIndexingErrors: false };
          }
          const pageIndex = changedRequests.length;
          changedRequests.push({ chainId, afterId });
          const lastRateAt = rateBase + BigInt(pageIndex);
          const rows = Array.from({ length: pageSize }, (_, index) => ({
            id: `421614-81-${String(pageIndex).padStart(3, '0')}-${String(index).padStart(4, '0')}`,
            vault: VAULT_1,
            deployedAt: NOW - 30n * DAY,
            lastRate: 2n * E18,
            lastRateAt,
            startRate7d: E18,
          }));
          return { rows, headTimestamp: NOW, hasIndexingErrors: false };
        },
        async fetchVaultsPage() {
          return { rows: [], headTimestamp: NOW, hasIndexingErrors: false };
        },
        async fetchVerseIdsByVault(_chainId, vaults) {
          return new Map(vaults.map((vault) => [vault.toLowerCase(), 81n]));
        },
      };
      world.deps.reader = fakeReader;

      await world.run();

      // The 51st page is not requested: the round stops at the page budget.
      expect(changedRequests).toHaveLength(50);
      const { rows } = await pool.query<{ changed_through: string | null }>(
        `SELECT changed_through::text AS changed_through FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      // The watermark is the last processed rate, not the first page's head;
      // the next round re-reads from there with overlap.
      expect(rows[0]?.changed_through).toBe((rateBase + 49n).toString());
    } finally {
      await world.pool.end();
    }
  });

  it('keeps an accrual that appears only after the indexer head catches up', async () => {
    const world = await setupWorld();
    try {
      await seedVerse(pool, { verseId: 61n, chainId: CHAIN_A, landed: [CHAIN_A] });
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 61n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW - 20n * MINUTE,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        }),
      );
      // The indexer head is 30 minutes behind: the accrual 20 minutes ago is not
      // visible yet, so the first round cannot read it. The head arrives as a
      // BigInt string here, exercising both wire shapes.
      world.graphA.headTimestamp = NOW - 30n * MINUTE;
      world.graphA.headTimestampAsString = true;
      await world.run();
      expect((await metricRow(pool, 61n, CHAIN_A))?.staking_apr).toBeNull();
      const { rows } = await pool.query<{ changed_through: string | null }>(
        `SELECT changed_through::text AS changed_through FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(rows[0]?.changed_through).toBe((NOW - 30n * MINUTE).toString());

      // Next round: the indexer caught up. The watermark is the previous indexed
      // head, so the query still reaches back before the missed accrual.
      world.clock.now = NOW + HOUR;
      world.graphA.headTimestamp = NOW + HOUR;
      world.graphA.headTimestampAsString = false;
      await world.run();
      expect((await metricRow(pool, 61n, CHAIN_A))?.staking_apr).toBe('2.607142');
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the watermark when the response carries no head', async () => {
    const world = await setupWorld();
    try {
      world.graphA.headTimestamp = null;
      await seedVerse(pool, { verseId: 71n, chainId: CHAIN_A, landed: [CHAIN_A] });
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 71n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        }),
      );
      await world.run();
      expect((await metricRow(pool, 71n, CHAIN_A))?.staking_apr).toBe('2.607142');
      // A missing head cannot prove coverage: the watermark must stay at the
      // initial value so the next round re-reads the same window.
      const { rows } = await pool.query<{ changed_through: string | null }>(
        `SELECT changed_through::text AS changed_through FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(rows[0]?.changed_through).toBe((NOW - 10n * MINUTE).toString());
    } finally {
      await world.pool.end();
    }
  });

  it('does not skip a later-visible accrual after a null-head round', async () => {
    const world = await setupWorld();
    try {
      world.graphA.headTimestamp = NOW;
      await world.run(); // complete the sweep at the real head NOW
      await seedVerse(pool, { verseId: 161n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '161'`,
        [(NOW - 10n * DAY).toString()],
      );

      // Round 2: no `_meta` head. The watermark must not advance to the wall
      // clock, or round 3 would start after an accrual that only becomes
      // visible once the indexer catches up.
      world.clock.now = NOW + HOUR;
      world.graphA.headTimestamp = null;
      await world.run();
      const { rows: afterNull } = await pool.query<{ changed_through: string | null }>(
        `SELECT changed_through::text AS changed_through FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(afterNull[0]?.changed_through).toBe(NOW.toString());

      // The accrual lands after the null-head round; round 3 must still see it.
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 161n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 60n * DAY,
          lastRateAt: NOW + 30n * MINUTE,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        }),
      );
      world.clock.now = NOW + 2n * HOUR;
      world.graphA.headTimestamp = NOW + 2n * HOUR;
      const result = await world.run();
      expect(result.written).toBe(1);
      expect((await metricRow(pool, 161n, CHAIN_A))?.staking_apr).toBe('2.607142');
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the sweep cursor and skips decay when a sweep page mapping read fails', async () => {
    const world = await setupWorld();
    try {
      world.graphA.headTimestamp = null;
      // One old vault: the change probe is empty, so only the sweep reads it.
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_2,
          deployedAt: NOW - 60n * DAY,
          lastRateAt: NOW - 30n * DAY,
        }),
      );
      await seedVerse(pool, { verseId: 81n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '81'`,
        [(NOW - 10n * DAY).toString()],
      );

      world.graphA.failVerseMap = true;
      const failed = await world.run();
      expect(failed.written).toBe(0);
      expect((await metricRow(pool, 81n, CHAIN_A))?.staking_apr).toBe('1.500000');
      const state = () =>
        pool
          .query<{ sweep_cursor: string | null; swept_at: string | null }>(
            `SELECT sweep_cursor, swept_at::text AS swept_at
             FROM rollup_apr_state WHERE chain_id = $1`,
            [CHAIN_A],
          )
          .then(({ rows }) => rows[0]);
      // '' marks a started sweep whose first page failed; it resumes next round.
      expect((await state())?.sweep_cursor).toBe('');
      expect((await state())?.swept_at).toBeNull();

      world.graphA.failVerseMap = false;
      world.graphA.headTimestamp = NOW; // a real sweep can now prove the head
      const healed = await world.run();
      expect(healed.written).toBe(1); // the decay applies once the sweep can read
      expect((await metricRow(pool, 81n, CHAIN_A))?.staking_apr).toBe('0.000000');
      expect((await state())?.swept_at).not.toBeNull();
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the stored APR when the indexed head is stale, then decays once it is fresh', async () => {
    const world = await setupWorld();
    try {
      await seedVerse(pool, { verseId: 121n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '121'`,
        [(NOW - 10n * DAY).toString()],
      );
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 121n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 60n * DAY,
          lastRateAt: NOW - 10n * DAY,
        }),
      );
      // The indexer is two hours behind: "no newer accrual" cannot be proved.
      world.graphA.headTimestamp = NOW - 2n * HOUR;
      const stale = await world.run();
      expect(stale.written).toBe(0);
      expect((await metricRow(pool, 121n, CHAIN_A))?.staking_apr).toBe('1.500000');
      const { rows: staleState } = await pool.query<{
        swept_head: string | null;
        sweep_cursor: string | null;
      }>(
        `SELECT swept_head::text AS swept_head, sweep_cursor
         FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(staleState[0]?.swept_head).toBeNull();
      // A stale short page must reset the cursor so the next round re-sweeps.
      expect(staleState[0]?.sweep_cursor).toBeNull();

      // Once the indexer catches up, the sweep proves the window and the same
      // row is allowed to decay.
      world.graphA.headTimestamp = NOW;
      world.clock.now = NOW + 30n * MINUTE;
      const fresh = await world.run();
      expect(fresh.written).toBe(1);
      expect((await metricRow(pool, 121n, CHAIN_A))?.staking_apr).toBe('0.000000');
      const { rows: freshState } = await pool.query<{ swept_head: string | null }>(
        `SELECT swept_head::text AS swept_head FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(freshState[0]?.swept_head).toBe(NOW.toString());
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the stored APR while the subgraph reports indexing errors, then decays once clear', async () => {
    const world = await setupWorld();
    try {
      await seedVerse(pool, { verseId: 131n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '131'`,
        [(NOW - 10n * DAY).toString()],
      );
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 131n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 60n * DAY,
          lastRateAt: NOW - 10n * DAY,
        }),
      );
      world.graphA.hasIndexingErrors = true;
      const errored = await world.run();
      expect(errored.written).toBe(0);
      expect((await metricRow(pool, 131n, CHAIN_A))?.staking_apr).toBe('1.500000');
      const { rows: erroredState } = await pool.query<{
        swept_head: string | null;
        changed_through: string | null;
      }>(
        `SELECT swept_head::text AS swept_head, changed_through::text AS changed_through
         FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(erroredState[0]?.swept_head).toBeNull();
      // The indexing-error page must not advance the watermark: the next round
      // has to re-read the same window.
      expect(erroredState[0]?.changed_through).toBe((NOW - 10n * MINUTE).toString());

      world.graphA.hasIndexingErrors = false;
      const healed = await world.run();
      expect(healed.written).toBe(1);
      expect((await metricRow(pool, 131n, CHAIN_A))?.staking_apr).toBe('0.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the decay open across a fresh incremental round after the weekly sweep', async () => {
    const world = await setupWorld();
    try {
      world.graphA.headTimestamp = NOW;
      await world.run(); // first sweep completes at the real head NOW
      await seedVerse(pool, { verseId: 141n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '141'`,
        [(NOW - 10n * DAY).toString()],
      );

      // Two hours later the head is fresh again while the weekly sweep is not
      // due. The completed-sweep proof comes from an earlier round; the current
      // freshness comes from this incremental round, so the quiet row must still decay.
      world.clock.now = NOW + 2n * HOUR;
      world.graphA.headTimestamp = NOW + 2n * HOUR;
      const result = await world.run();
      expect(result.written).toBe(1);
      expect((await metricRow(pool, 141n, CHAIN_A))?.staking_apr).toBe('0.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('marks the chain degraded when the incremental head is stale', async () => {
    const world = await setupWorld();
    try {
      world.graphA.headTimestamp = NOW;
      await world.run(); // first sweep completes at the real head NOW
      await seedVerse(pool, { verseId: 151n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '151'`,
        [(NOW - 10n * DAY).toString()],
      );

      // The head does not move and the weekly sweep is not due: the lane cannot
      // prove the current source is fresh, so the decay must stay closed and the
      // round must count as degraded for the per-chain failure counter.
      world.clock.now = NOW + 2n * HOUR;
      const result = await world.run();
      expect(result.written).toBe(0);
      expect((await metricRow(pool, 151n, CHAIN_A))?.staking_apr).toBe('1.500000');
      const { rows } = await pool.query<{ failures: number }>(
        `SELECT failures FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(rows[0]?.failures).toBe(1);
    } finally {
      await world.pool.end();
    }
  });

  it('forces a fresh sweep when the stored state has no sweep head', async () => {
    const world = await setupWorld();
    try {
      world.graphA.headTimestamp = NOW;
      await world.run(); // completed sweep at NOW
      await pool.query(`UPDATE rollup_apr_state SET swept_head = NULL WHERE chain_id = $1`, [
        CHAIN_A,
      ]);
      await seedVerse(pool, { verseId: 171n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '171'`,
        [(NOW - 10n * DAY).toString()],
      );
      const result = await world.run();
      expect(result.written).toBe(1);
      expect((await metricRow(pool, 171n, CHAIN_A))?.staking_apr).toBe('0.000000');
      const { rows } = await pool.query<{ swept_head: string | null }>(
        `SELECT swept_head::text AS swept_head FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(rows[0]?.swept_head).toBe(NOW.toString());
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the decay closed while a re-sweep is in flight without a sweep head', async () => {
    const world = await setupWorld();
    world.deps.sweepPagesPerRound = 1;
    world.deps.bootstrapPagesPerRound = 1;
    try {
      world.graphA.headTimestamp = NOW;
      await world.run(); // completed empty sweep at NOW
      await pool.query(`UPDATE rollup_apr_state SET swept_head = NULL WHERE chain_id = $1`, [
        CHAIN_A,
      ]);
      for (let i = 0; i < 1_500; i += 1) {
        const vault = `0x${(i + 1).toString(16).padStart(40, '0')}`;
        world.graphA.vaults.push(
          vaultRow({
            chainId: CHAIN_A,
            vault,
            deployedAt: NOW - 60n * DAY,
            lastRateAt: NOW - 30n * DAY,
          }),
        );
      }
      await seedVerse(pool, { verseId: 181n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '181'`,
        [(NOW - 10n * DAY).toString()],
      );
      const result = await world.run();
      expect(result.written).toBe(0);
      expect((await metricRow(pool, 181n, CHAIN_A))?.staking_apr).toBe('1.500000');
      const { rows } = await pool.query<{
        swept_head: string | null;
        sweep_cursor: string | null;
      }>(
        `SELECT swept_head::text AS swept_head, sweep_cursor
         FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(rows[0]?.swept_head).toBeNull();
      expect(rows[0]?.sweep_cursor).not.toBeNull();
    } finally {
      await world.pool.end();
    }
  });

  it('decays per chain: a degraded chain keeps its value, a fresh one decays', async () => {
    const world = await setupWorld();
    try {
      await world.run(); // both chains complete the empty sweep: swept_at fresh, failures 0
      await seedVerse(pool, { verseId: 91n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await seedVerse(pool, { verseId: 92n, chainId: CHAIN_B, landed: [CHAIN_B] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '91'`,
        [(NOW - 10n * DAY).toString()],
      );
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 84532
         WHERE verse_id = '92'`,
        [(NOW - 10n * DAY).toString()],
      );

      world.graphA.failVaultReads = true; // chain A's anchors are not proved fresh
      const degraded = await world.run();
      expect(degraded.written).toBe(1); // chain B's row decays, chain A's does not
      expect((await metricRow(pool, 92n, CHAIN_B))?.staking_apr).toBe('0.000000');
      expect((await metricRow(pool, 91n, CHAIN_A))?.staking_apr).toBe('1.500000');

      world.graphA.failVaultReads = false;
      const healed = await world.run();
      expect(healed.written).toBe(1);
      expect((await metricRow(pool, 91n, CHAIN_A))?.staking_apr).toBe('0.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('reports a health error only after repeated degraded rounds', async () => {
    const world = await setupWorld();
    try {
      world.graphA.failVaultReads = true;
      await world.run(); // failures 1
      await world.run(); // failures 2
      await expect(world.run()).rejects.toThrow('degraded for 3 consecutive rounds'); // failures 3

      world.graphA.failVaultReads = false;
      const healed = await world.run();
      const { rows } = await pool.query<{ failures: number }>(
        `SELECT failures FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(rows[0]?.failures).toBe(0);
      expect(healed.written).toBe(0);
    } finally {
      await world.pool.end();
    }
  });

  it('hands a missing verse_totals row to the structure lane and retries the write', async () => {
    const world = await setupWorld();
    try {
      await world.run(); // sweep complete, watermark stored, chain clean
      await seedVerse(pool, { verseId: 101n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(`DELETE FROM verse_totals WHERE verse_id = '101'`);
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 101n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        }),
      );
      for (const graph of [world.graphA, world.graphB, world.graphC]) graph.requests.length = 0;

      const first = await world.run();
      expect(first.written).toBe(0);
      const { rows: queued } = await pool.query<{ verse_id: string }>(
        `SELECT verse_id::text AS verse_id FROM dirty WHERE lane = 'structure' AND chain_id = 421614`,
      );
      expect(queued.map((row) => row.verse_id)).toEqual(['101']);
      // The watermark rewound onto the missed accrual instead of stepping over it.
      const { rows: state } = await pool.query<{ changed_through: string | null }>(
        `SELECT changed_through::text AS changed_through FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(state[0]?.changed_through).toBe((NOW - 1n).toString());

      // The structure lane's repair: the totals row exists again and the queue
      // entry is settled (the structure lane clears it; simulated here).
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids)
         VALUES ('101', 'UUSD', false, ARRAY[421614]::int[])`,
      );
      await pool.query(`DELETE FROM dirty WHERE lane = 'structure' AND verse_id = '101'`);

      const second = await world.run();
      expect(second.written).toBe(1);
      expect((await metricRow(pool, 101n, CHAIN_A))?.staking_apr).toBe('2.607142');
    } finally {
      await world.pool.end();
    }
  });

  it('degrades a failed APR row and rewinds to retry it next round', async () => {
    const world = await setupWorld();
    try {
      await world.run();
      await seedVerse(pool, { verseId: 111n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '111'`,
        [(NOW - 10n * DAY).toString()],
      );
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 111n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        }),
      );
      world.deps.hooks = { failVerseWrite: (verseId) => verseId === 111n };
      for (const graph of [world.graphA, world.graphB, world.graphC]) graph.requests.length = 0;

      const failed = await world.run();
      expect(failed.written).toBe(0);
      // The stale anchor is degraded (NULL), so the decay cannot turn it into a
      // fabricated 0 while the write is being retried.
      const { rows: anchor } = await pool.query<{ last_rate_at: string | null }>(
        `SELECT last_rate_at::text AS last_rate_at FROM verse_totals WHERE verse_id = '111'`,
      );
      expect(anchor[0]?.last_rate_at).toBeNull();
      const { rows: state } = await pool.query<{ changed_through: string | null }>(
        `SELECT changed_through::text AS changed_through FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(state[0]?.changed_through).toBe((NOW - 1n).toString());

      world.deps.hooks = {};
      const healed = await world.run();
      expect(healed.written).toBe(1);
      expect((await metricRow(pool, 111n, CHAIN_A))?.staking_apr).toBe('2.607142');
      const { rows: anchor2 } = await pool.query<{ last_rate_at: string | null }>(
        `SELECT last_rate_at::text AS last_rate_at FROM verse_totals WHERE verse_id = '111'`,
      );
      expect(anchor2[0]?.last_rate_at).toBe(NOW.toString());
    } finally {
      await world.pool.end();
    }
  });

  it('decays a quiet APR to zero with a local UPDATE after the sweep is complete', async () => {
    const world = await setupWorld();
    try {
      await world.run(); // complete the empty first sweep and store the watermark
      await seedVerse(pool, { verseId: 41n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '41'`,
        [(NOW - 10n * DAY).toString()],
      );
      for (const graph of [world.graphA, world.graphB, world.graphC]) graph.requests.length = 0;

      const result = await world.run();
      // One empty watermark probe, not a vault walk: the decay itself is local.
      const probes = world.graphA.requests.filter((request) => request.query.includes('vaults('));
      expect(probes).toHaveLength(1);
      expect(probes[0]?.variables.since).not.toBeUndefined();
      expect(
        world.graphA.requests.filter((request) => request.query.includes('yieldVault_in')),
      ).toHaveLength(0);
      expect(result.written).toBe(1);
      expect((await metricRow(pool, 41n, CHAIN_A))?.staking_apr).toBe('0.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('resumes the backlog sweep from its cursor and restarts it weekly', async () => {
    const world = await setupWorld();
    world.deps.sweepPagesPerRound = 1;
    world.deps.bootstrapPagesPerRound = 1;
    try {
      // Two Graph pages: 1,000 + 500 vaults with no verse mapping.
      for (let i = 0; i < 1_500; i += 1) {
        const vault = `0x${(i + 1).toString(16).padStart(40, '0')}`;
        world.graphA.vaults.push(
          vaultRow({
            chainId: CHAIN_A,
            vault,
            deployedAt: NOW - 60n * DAY,
            lastRateAt: NOW - 30n * DAY,
          }),
        );
      }
      const state = () =>
        pool
          .query<{ sweep_cursor: string | null; swept_at: string | null }>(
            `SELECT sweep_cursor, swept_at::text AS swept_at
             FROM rollup_apr_state WHERE chain_id = $1`,
            [CHAIN_A],
          )
          .then(({ rows }) => rows[0]);

      await world.run(); // first page only; the cursor must survive the round
      expect((await state())?.sweep_cursor).not.toBeNull();
      expect((await state())?.swept_at).toBeNull();

      await world.run(); // second page completes the sweep
      expect((await state())?.sweep_cursor).toBeNull();
      expect((await state())?.swept_at).toBe(NOW.toString());

      // A completed sweep is redone after the weekly interval.
      world.deps.sweepPagesPerRound = 50;
      world.clock.now = NOW + 7n * DAY + HOUR;
      await world.run();
      expect((await state())?.sweep_cursor).toBeNull();
      expect((await state())?.swept_at).toBe((NOW + 7n * DAY + HOUR).toString());
    } finally {
      await world.pool.end();
    }
  });

  it('decays in bounded batches so one round cannot exceed the statement timeout', async () => {
    const world = await setupWorld();
    world.deps.decayBatchRows = 100;
    try {
      await world.run(); // complete the empty sweep and store the watermark
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, staking_apr, last_rate_at, apr_chain_id)
         SELECT g, 'UUSD', 1.5, $1::bigint, 421614 FROM generate_series(2001, 2250) AS g`,
        [(NOW - 10n * DAY).toString()],
      );

      const result = await world.run();
      // 250 rows with a 100-row batch: one batch in the loop would leave 150.
      expect(result.written).toBe(250);
      const { rows } = await pool.query<{ n: string }>(
        `SELECT count(*)::text AS n FROM verse_totals WHERE staking_apr = 0`,
      );
      expect(rows[0]?.n).toBe('250');
    } finally {
      await world.pool.end();
    }
  });

  it('skips the quiet-window decay when a chain read fails', async () => {
    const world = await setupWorld();
    try {
      await world.run(); // complete the empty sweep and store the watermark
      await seedVerse(pool, { verseId: 51n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '51'`,
        [(NOW - 10n * DAY).toString()],
      );

      world.graphA.failVaultReads = true;
      const failed = await world.run();
      // A failed read leaves the anchor stale; decaying now would fabricate a 0.
      expect(failed.written).toBe(0);
      expect((await metricRow(pool, 51n, CHAIN_A))?.staking_apr).toBe('1.500000');

      world.graphA.failVaultReads = false;
      const healed = await world.run();
      expect(healed.written).toBe(1);
      expect((await metricRow(pool, 51n, CHAIN_A))?.staking_apr).toBe('0.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('skips the decay for a chain whose APR state read fails', async () => {
    const world = await setupWorld();
    try {
      await world.run(); // complete the empty sweep and store the watermark
      await seedVerse(pool, { verseId: 55n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '55'`,
        [(NOW - 10n * DAY).toString()],
      );

      const realPool = world.pool;
      let failStateRead = true;
      const flakyPool = {
        query: (text: string, params?: unknown[]) => {
          if (failStateRead && text.includes('FROM rollup_apr_state') && params?.[0] === CHAIN_A) {
            failStateRead = false;
            throw new Error('state read failed (test)');
          }
          return realPool.query(text, params as unknown[]);
        },
      } as unknown as Pool;
      world.deps.pool = flakyPool;

      const result = await world.run();
      // No state row proof for chain A this round: its row must keep the stored
      // APR instead of decaying to 0. The other chains still run normally.
      expect(result.written).toBe(0);
      expect((await metricRow(pool, 55n, CHAIN_A))?.staking_apr).toBe('1.500000');
    } finally {
      await world.pool.end();
    }
  });

  it('surfaces a lane error when every chain APR read fails', async () => {
    const world = await setupWorld();
    try {
      world.graphA.failVaultReads = true;
      world.graphB.failVaultReads = true;
      world.graphC.failVaultReads = true;
      await expect(world.run()).rejects.toThrow('APR read failed on every chain');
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
      await seedBucket(pool, {
        verseId: 21n,
        chainId: CHAIN_A,
        hourStart: NOW - 30n * HOUR,
        volume: 9n * E18,
      });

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

  it('makes a no-trade verse a real zero without a bucket-table candidate scan', async () => {
    const world = await setupWorld();
    try {
      // The structure/reconcile/backfill inserts omit volume_uasset_24h, so
      // the column default publishes the real zero before the verse
      // ever trades — no stale-bucket candidate arm is needed for it.
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage)
         VALUES (41, $1, 'locked')`,
        [CHAIN_A],
      );
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids)
         VALUES (41, 'UUSD', false, $1::int[])`,
        [[CHAIN_A]],
      );
      expect((await metricRow(pool, 41n, CHAIN_A))?.volume_uasset_24h).toBe('0');

      const result = await world.run();
      expect(result).toMatchObject({ scanned: 0, written: 0 });
      expect((await metricRow(pool, 41n, CHAIN_A))?.volume_uasset_24h).toBe('0');
    } finally {
      await world.pool.end();
    }
  });

  it('commits the volume write before throwing when every chain APR read fails', async () => {
    const world = await setupWorld();
    try {
      world.graphA.failVaultReads = true;
      world.graphB.failVaultReads = true;
      world.graphC.failVaultReads = true;
      await seedVerse(world.pool, { verseId: 99n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await seedBucket(world.pool, {
        verseId: 99n,
        chainId: CHAIN_A,
        hourStart: NOW - 3_600n,
        volume: 5n,
      });

      await expect(world.run()).rejects.toThrow(/APR read failed on every chain/);

      expect((await metricRow(world.pool, 99n, CHAIN_A))?.volume_uasset_24h).toBe('5');
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the first chain that resolves a vault when two chains map the same vault', async () => {
    const world = await setupWorld();
    try {
      await seedVerse(world.pool, {
        verseId: 13n,
        chainId: CHAIN_A,
        landed: [CHAIN_A, CHAIN_B],
        apr: '0',
      });
      await seedVerse(world.pool, {
        verseId: 13n,
        chainId: CHAIN_B,
        landed: [CHAIN_A, CHAIN_B],
        apr: '0',
      });

      // config.chains is ascending, so chain B is resolved first: +5% over 7
      // days -> 2.607142.
      world.graphB.vaultedVerses.push(vaulted(CHAIN_B, 13n, VAULT_3));
      world.graphB.vaults.push(
        vaultRow({
          chainId: CHAIN_B,
          vault: VAULT_3,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        }),
      );
      // Chain A: +10% over 7 days -> 5.214285; must not overwrite chain B.
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 13n, VAULT_3));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_3,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_100n * 10n ** 15n,
          startRate7d: E18,
        }),
      );

      await world.run();

      expect((await metricRow(world.pool, 13n, CHAIN_A))?.staking_apr).toBe('2.607142');
      expect((await metricRow(world.pool, 13n, CHAIN_B))?.staking_apr).toBe('2.607142');
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the watermark when its UPDATE fails and still completes the round', async () => {
    const world = await setupWorld();
    const originalQuery = world.pool.query.bind(world.pool);
    const failingPool = world.pool as Pool & { query: typeof originalQuery };
    failingPool.query = ((text: string, params?: unknown[]) => {
      if (typeof text === 'string' && text.includes('SET changed_through')) {
        return Promise.reject(new Error('injected watermark failure'));
      }
      return originalQuery(text, params);
    }) as typeof originalQuery;

    try {
      world.deps.pool = failingPool;
      await seedVerse(world.pool, { verseId: 41n, chainId: CHAIN_A, landed: [CHAIN_A] });
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 41n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        }),
      );

      await expect(world.run()).resolves.toBeDefined();
      const { rows } = await originalQuery(
        `SELECT changed_through::text AS changed_through FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      // The state-row INSERT installed the initial watermark and the failed
      // UPDATE was swallowed: no advance to `now`, and the round completed.
      expect(rows[0]?.changed_through).toBe((NOW - 10n * MINUTE).toString());
    } finally {
      await world.pool.end();
    }
  });

  it('bills the pacer for bucket, APR, decay and volume writes', async () => {
    const world = await setupWorld();
    const paced: number[] = [];
    world.deps.pacer = {
      pace: async (rows: number) => {
        paced.push(rows);
      },
    } as unknown as Pacer;

    try {
      await seedVerse(world.pool, { verseId: 51n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await seedBucket(world.pool, {
        verseId: 51n,
        chainId: CHAIN_A,
        hourStart: NOW - 3_600n,
        volume: 7n,
      });
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 51n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        }),
      );

      await world.run();

      // Any write path that forgot the pacer leaves this empty. Exact counts are
      // batch-shape dependent, so assert that the round billed at least once.
      expect(paced.length).toBeGreaterThan(0);
      expect(paced.reduce((sum, rows) => sum + rows, 0)).toBeGreaterThan(0);
    } finally {
      await world.pool.end();
    }
  });
});

afterEach(async () => {
  await Promise.all(openServers.splice(0).map((server) => server.close()));
});

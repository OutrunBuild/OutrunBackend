// Price lane contract: real Postgres rows behind fake Graph HTTP ports
// (node:http on 127.0.0.1) serving the two price-lane documents — the rolling
// VerseHourData window and the main-pool batch read. Money-path numerics
// round-trip as strings -> BigInt; nothing on the money path touches Number.
import { createServer, type Server } from 'node:http';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

import { pino } from 'pino';
import { Pool } from 'pg';
import { runner } from 'node-pg-migrate';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';

import { loadConfig } from '../src/config.ts';
import { createDirtyStore } from '../src/ingest/dirty.ts';
import {
  createPriceGraphReader,
  runPriceLane,
  type PriceLaneDeps,
  type PriceLaneResult,
} from '../src/lanes/price.ts';

const CHAIN_A = 421614;
const CHAIN_B = 84532;
const CHAIN_C = 11155111;
// Follow config/chains.json (loadConfig reads the same file) so fixtures never drift from it.
const UUSD = (
  JSON.parse(readFileSync(new URL('../config/chains.json', import.meta.url), 'utf8')) as {
    chains: Record<string, { treasuryWhitelist: { symbol: string; address: string }[] }>;
  }
).chains[String(CHAIN_A)].treasuryWhitelist
  .find((t) => t.symbol === 'UUSD')!
  .address.toLowerCase();
const MEMECOIN = '0x00000000000000000000000000000000000000aa';
const OTHER_A = '0x00000000000000000000000000000000000000b1';
const OTHER_B = '0x00000000000000000000000000000000000000b2';
const E18 = 10n ** 18n;
const Q96 = 1n << 96n; // sqrt price 1.0
const Q97 = 1n << 97n; // sqrt price 4.0 (sqrtPriceX96² = 4 × 2^192)
const silentLogger = pino({ enabled: false });

// ---------------------------------------------------------------------------
// Fake Graph port (one per chain): rolling-hour keyset + main-pool batch reads
// ---------------------------------------------------------------------------

type FakeHour = {
  id: string;
  chainId: number;
  verseId: string;
  hourStart: string;
  volumeUAsset: string;
};

type FakePool = {
  id: string;
  chainId: number;
  verseId: string;
  currency0: string;
  currency1: string;
  lastSqrtPriceX96: string | null;
};

type RecordedRequest = { query: string; variables: Record<string, unknown> };

/** Faithful graph-node semantics for `hourStart_gte` + `hourStart_lt` + `id_gt` + first. */
function hourKeysetPage(hours: FakeHour[], variables: Record<string, unknown>): FakeHour[] {
  const since = BigInt(String(variables.since));
  const until = variables.until === undefined ? null : BigInt(String(variables.until));
  const afterId = String(variables.afterId ?? '');
  const first = Number(variables.first);
  return hours
    .filter(
      (row) =>
        BigInt(row.hourStart) >= since &&
        (until === null || BigInt(row.hourStart) < until) &&
        row.id > afterId,
    )
    .sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0))
    .slice(0, first);
}

class FakePriceGraph {
  readonly url: string;
  readonly requests: RecordedRequest[] = [];
  hours: FakeHour[] = [];
  pools: FakePool[] = [];
  /** When set, every request answers HTTP 503 (a chain-wide Graph outage). */
  failing = false;

  private readonly server: Server;

  private constructor(server: Server, url: string) {
    this.server = server;
    this.url = url;
  }

  static async start(): Promise<FakePriceGraph> {
    let graph: FakePriceGraph | undefined;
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
        if (target.failing) {
          res.statusCode = 503;
          res.setHeader('content-type', 'application/json');
          res.end(JSON.stringify({ errors: [{ message: 'fake price graph is down' }] }));
          return;
        }
        target.requests.push({ query: body.query, variables: body.variables ?? {} });
        res.setHeader('content-type', 'application/json');
        res.end(JSON.stringify(target.respond(body.variables ?? {}, body.query)));
      });
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const address = server.address();
    if (address === null || typeof address === 'string') {
      throw new Error('fake price graph did not return an ephemeral port');
    }
    graph = new FakePriceGraph(server, `http://127.0.0.1:${address.port}/graphql`);
    return graph;
  }

  private respond(variables: Record<string, unknown>, query: string): unknown {
    if (query.includes('verseHourDatas')) {
      return { data: { verseHourDatas: hourKeysetPage(this.hours, variables) } };
    }
    if (query.includes('verseId_in')) {
      const wanted = (variables.ids as string[]).map((id) => BigInt(id));
      return {
        data: {
          pools: this.pools.filter((pool) => wanted.some((id) => id === BigInt(pool.verseId))),
        },
      };
    }
    return { errors: [{ message: `fake price graph: unexpected query ${query}` }] };
  }

  async close(): Promise<void> {
    await new Promise<void>((resolve, reject) =>
      this.server.close((error) => (error === undefined ? resolve() : reject(error))),
    );
  }
}

// ---------------------------------------------------------------------------
// World assembly: pools, migrations, lane deps
// ---------------------------------------------------------------------------

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

type World = {
  pool: Pool;
  graphA: FakePriceGraph;
  graphB: FakePriceGraph;
  graphC: FakePriceGraph;
  deps: PriceLaneDeps;
  run: () => Promise<PriceLaneResult>;
};

const openServers: Array<{ close: () => Promise<void> }> = [];

async function setupWorld(): Promise<World> {
  const graphA = await FakePriceGraph.start();
  const graphB = await FakePriceGraph.start();
  const graphC = await FakePriceGraph.start();
  openServers.push(graphA, graphB, graphC);

  const pool = new Pool({ connectionString: databaseUrl });
  const config = loadConfig({
    DATABASE_URL: databaseUrl,
    RECOMPUTE_TOKEN: 'test-token',
    SUBGRAPH_URL_421614: graphA.url,
    SUBGRAPH_URL_84532: graphB.url,
    SUBGRAPH_URL_11155111: graphC.url,
  });
  const deps: PriceLaneDeps = {
    pool,
    config,
    reader: createPriceGraphReader(config),
    dirty: createDirtyStore(pool),
    logger: silentLogger,
  };
  return { pool, graphA, graphB, graphC, deps, run: () => runPriceLane(deps) };
}

type MarketRow = {
  local_market_value_uasset: string | null;
  chain_market_cap_uasset: string | null;
  market_cap_uasset: string | null;
};

async function marketRow(
  pool: Pool,
  verseId: bigint,
  chainId: number,
): Promise<MarketRow | undefined> {
  const { rows } = await pool.query<MarketRow>(
    `SELECT m.local_market_value_uasset::text AS local_market_value_uasset,
            m.chain_market_cap_uasset::text AS chain_market_cap_uasset,
            t.market_cap_uasset::text AS market_cap_uasset
     FROM verse_metrics m
     LEFT JOIN verse_totals t ON t.verse_id = m.verse_id
     WHERE m.verse_id = $1::numeric AND m.chain_id = $2`,
    [verseId.toString(), chainId],
  );
  return rows[0];
}

type StoredMarket = { local: bigint | null; chainCap: bigint | null; marketCap: bigint | null };

const OLD_UPDATED_AT = '2020-01-01T00:00:00Z';

/** Write the three market columns as a previous round would have left them. */
async function seedStoredMarket(
  pool: Pool,
  verseId: bigint,
  chainId: number,
  stored: StoredMarket,
): Promise<void> {
  const asNumeric = (value: bigint | null) => (value === null ? null : value.toString());
  await pool.query(
    `UPDATE verse_metrics
     SET local_market_value_uasset = $3::numeric,
         chain_market_cap_uasset = $4::numeric,
         updated_at = $5::timestamptz
     WHERE verse_id = $1::numeric AND chain_id = $2`,
    [
      verseId.toString(),
      chainId,
      asNumeric(stored.local),
      asNumeric(stored.chainCap),
      OLD_UPDATED_AT,
    ],
  );
  await pool.query(
    `UPDATE verse_totals
     SET market_cap_uasset = $2::numeric, updated_at = $3::timestamptz
     WHERE verse_id = $1::numeric`,
    [verseId.toString(), asNumeric(stored.marketCap), OLD_UPDATED_AT],
  );
}

async function updatedAtOf(
  pool: Pool,
  verseId: bigint,
  chainId: number,
): Promise<string | undefined> {
  const { rows } = await pool.query<{ updated_at: string }>(
    `SELECT updated_at::text AS updated_at FROM verse_metrics
     WHERE verse_id = $1::numeric AND chain_id = $2`,
    [verseId.toString(), chainId],
  );
  return rows[0]?.updated_at;
}

async function seedVerse(
  pool: Pool,
  p: {
    verseId: bigint;
    chainId: number;
    stage: string;
    landed: number[];
    normal?: bigint;
    leverage?: bigint;
    /** Stored leverage_debt; defaults to ten times the leverage, null = unknown. */
    debt?: bigint | null;
    supply?: bigint | null;
  },
): Promise<void> {
  const normal = p.normal ?? 0n;
  const leverage = p.leverage ?? 0n;
  await pool.query(
    `INSERT INTO verse_metrics (
       verse_id, chain_id, stage, genesis_raised, leverage_interest, leverage_debt, local_supply)
     VALUES ($1::numeric, $2, $3, $4::numeric, $5::numeric, $7::numeric, $6::numeric)`,
    [
      p.verseId.toString(),
      p.chainId,
      p.stage,
      normal.toString(),
      leverage.toString(),
      p.supply === null || p.supply === undefined ? null : p.supply.toString(),
      p.debt === null ? null : (p.debt ?? leverage * 10n).toString(),
    ],
  );
  await pool.query(
    `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset)
     VALUES ($1::numeric, 'UUSD', false, $2::int[], $3::numeric)
     ON CONFLICT (verse_id) DO UPDATE SET
       landed_chain_ids = (
         SELECT ARRAY(SELECT DISTINCT u FROM unnest(verse_totals.landed_chain_ids || EXCLUDED.landed_chain_ids) AS u ORDER BY u)
       ),
       size_uasset = verse_totals.size_uasset + EXCLUDED.size_uasset`,
    [p.verseId.toString(), p.landed, (normal + leverage).toString()],
  );
}

function hour(chainId: number, verseId: bigint, hourStart: bigint): FakeHour {
  return {
    id: `${chainId}-${verseId.toString()}-${hourStart.toString()}`,
    chainId,
    verseId: verseId.toString(),
    hourStart: hourStart.toString(),
    volumeUAsset: '0',
  };
}

/** Main pool with the uAsset on currency0 (memecoin on currency1). */
function poolUAsset0(chainId: number, verseId: bigint, sqrt: bigint | null): FakePool {
  return {
    id: `${chainId}-pool-${verseId.toString()}`,
    chainId,
    verseId: verseId.toString(),
    currency0: UUSD,
    currency1: MEMECOIN,
    lastSqrtPriceX96: sqrt === null ? null : sqrt.toString(),
  };
}

/** Main pool with the memecoin on currency0 (uAsset on currency1). */
function poolMemecoin0(chainId: number, verseId: bigint, sqrt: bigint | null): FakePool {
  return {
    id: `${chainId}-pool-${verseId.toString()}`,
    chainId,
    verseId: verseId.toString(),
    currency0: MEMECOIN,
    currency1: UUSD,
    lastSqrtPriceX96: sqrt === null ? null : sqrt.toString(),
  };
}

type DirtyStateRow = {
  chain_id: number;
  verse_id: string;
  lane: string;
  attempts: number;
  last_error: string | null;
};

async function dirtyState(pool: Pool): Promise<DirtyStateRow[]> {
  const { rows } = await pool.query<DirtyStateRow>(
    'SELECT chain_id, verse_id::text AS verse_id, lane, attempts, last_error FROM dirty ORDER BY dirty.chain_id, dirty.verse_id',
  );
  return rows;
}

async function seedDirty(pool: Pool, chainId: number, verseId: bigint): Promise<void> {
  await pool.query(
    `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
     VALUES ($1, $2::numeric, 'price', 0, now())`,
    [chainId, verseId.toString()],
  );
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe.skipIf(!databaseUrl)('price lane', () => {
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
      'TRUNCATE verse_metrics, verse_totals, verse_volume_hour, hour_bucket_state, sync_state, threshold_state, dirty, service_heartbeat',
    );
  });

  afterAll(async () => {
    await pool.end();
  });

  it('writes one verse-level market cap to every landed row and recomputes dirty verses without trades', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      // Verse 7 landed on A+B+C: A and B locked with pools at price 4 (one on
      // each token-order branch), C still genesis contributing 0.7 × (6 + 40): the
      // 4 of interest borrows 40 of principal, and the principal funds the pool.
      await seedVerse(pool, {
        verseId: 7n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        normal: 5n * E18,
        supply: 400n * E18,
      });
      await seedVerse(pool, {
        verseId: 7n,
        chainId: CHAIN_B,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        leverage: 5n * E18,
        supply: 25n * E18,
      });
      await seedVerse(pool, {
        verseId: 7n,
        chainId: CHAIN_C,
        stage: 'genesis',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        normal: 6n * E18,
        leverage: 4n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 7n, Q97)); // 400 / 4 = 100
      world.graphB.pools.push(poolMemecoin0(CHAIN_B, 7n, Q97)); // 25 x 4 = 100
      // Two in-window buckets for verse 7 on A: one candidate, not two.
      world.graphA.hours.push(hour(CHAIN_A, 7n, now - 60n), hour(CHAIN_A, 7n, now - 3500n));
      // A stale bucket must not surface its verse this round.
      world.graphA.hours.push(hour(CHAIN_A, 33n, now - 7200n));
      await seedVerse(pool, {
        verseId: 33n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        supply: 1n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 33n, Q96));

      // Verse 9: dirty(price), no trades at all — still recomputed this round.
      await seedVerse(pool, {
        verseId: 9n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        normal: 3n * E18,
        supply: 10n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 9n, Q96)); // 10 x 1 = 10
      await seedDirty(pool, CHAIN_A, 9n);
      // Verse 99: dirty(price) but no verse_metrics rows yet — vacuously done.
      await seedDirty(pool, CHAIN_A, 99n);

      const result = await world.run();
      expect(result).toEqual({ scanned: 3, written: 2, staleKept: 0 }); // 7, 9, 99; 99 has no rows to write

      // The verse-level cap is identical on every landed row; per-chain columns differ.
      const expectedCap = ((2_322n * E18) / 10n).toString(); // 100 + 100 + (6+40) × 7/10 = 232.2
      expect(await marketRow(pool, 7n, CHAIN_A)).toEqual({
        local_market_value_uasset: (100n * E18).toString(),
        chain_market_cap_uasset: (100n * E18).toString(),
        market_cap_uasset: expectedCap,
      });
      expect(await marketRow(pool, 7n, CHAIN_B)).toEqual({
        local_market_value_uasset: (100n * E18).toString(),
        chain_market_cap_uasset: (100n * E18).toString(),
        market_cap_uasset: expectedCap,
      });
      expect(await marketRow(pool, 7n, CHAIN_C)).toEqual({
        local_market_value_uasset: null, // genesis chain: no pool, no local price value
        chain_market_cap_uasset: ((322n * E18) / 10n).toString(),
        market_cap_uasset: expectedCap,
      });
      // Three landed rows, one verse-level write: market_cap has one version.
      const { rows: totalsRows } = await pool.query<{ count: string }>(
        `SELECT count(*)::text AS count FROM verse_totals WHERE verse_id = '7'`,
      );
      expect(totalsRows[0]?.count).toBe('1');

      expect(await marketRow(pool, 9n, CHAIN_A)).toEqual({
        local_market_value_uasset: (10n * E18).toString(),
        chain_market_cap_uasset: (10n * E18).toString(),
        market_cap_uasset: (10n * E18).toString(),
      });

      // The stale-bucket verse was not a candidate: market columns untouched.
      expect(await marketRow(pool, 33n, CHAIN_A)).toEqual({
        local_market_value_uasset: null,
        chain_market_cap_uasset: null,
        market_cap_uasset: null,
      });

      // Both dirty rows cleared (99 vacuously: no rows existed to recompute).
      expect(await dirtyState(pool)).toEqual([]);

      // Pool reads: one batched verseId_in query per chain that needs one;
      // chain C (genesis rows only) never gets a pools query.
      const poolsQueries = (graph: FakePriceGraph) =>
        graph.requests.filter((request) => request.query.includes('verseId_in'));
      expect(poolsQueries(world.graphA).length).toBe(1);
      expect(poolsQueries(world.graphA)[0]!.variables.ids).toEqual(['7', '9']); // 33 was not a candidate
      expect(poolsQueries(world.graphB).length).toBe(1);
      expect(poolsQueries(world.graphB)[0]!.variables.ids).toEqual(['7']);
      expect(poolsQueries(world.graphC)).toEqual([]);
      // Chain C saw the rolling-window query (its verses simply had no buckets).
      expect(
        world.graphC.requests.some((request) => request.query.includes('verseHourDatas')),
      ).toBe(true);
    } finally {
      await world.pool.end();
    }
  });

  it("publishes the readable chains' partial sum; a verse with no readable chain is skipped", async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      // Verse 12 landed on A+B but B has no row yet: A's contribution stands as
      // the verse-level partial sum (never null for one missing chain).
      await seedVerse(pool, {
        verseId: 12n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B],
        supply: 50n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 12n, Q96));
      world.graphA.hours.push(hour(CHAIN_A, 12n, now - 60n));

      // Verse 15: pool currencies match neither side of the raise asset.
      await seedVerse(pool, {
        verseId: 15n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        supply: 7n * E18,
      });
      world.graphA.pools.push({
        id: `${CHAIN_A}-pool-15`,
        chainId: CHAIN_A,
        verseId: '15',
        currency0: OTHER_A,
        currency1: OTHER_B,
        lastSqrtPriceX96: Q96.toString(),
      });
      world.graphA.hours.push(hour(CHAIN_A, 15n, now - 60n));

      // Verse 16: pool exists but never reported a price.
      await seedVerse(pool, {
        verseId: 16n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        supply: 7n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 16n, null));
      world.graphA.hours.push(hour(CHAIN_A, 16n, now - 60n));

      // Verse 17: locked but local_supply was never read.
      await seedVerse(pool, {
        verseId: 17n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        supply: null,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 17n, Q96));
      world.graphA.hours.push(hour(CHAIN_A, 17n, now - 60n));

      const result = await world.run();
      // 12 is written from A alone; 15/16/17 have no readable chain and are
      // skipped (nothing published, nothing fabricated).
      expect(result).toEqual({ scanned: 4, written: 1, staleKept: 3 });

      expect(await marketRow(pool, 12n, CHAIN_A)).toEqual({
        local_market_value_uasset: (50n * E18).toString(),
        chain_market_cap_uasset: (50n * E18).toString(),
        market_cap_uasset: (50n * E18).toString(),
      });
      for (const verseId of [15n, 16n, 17n]) {
        expect(await marketRow(pool, verseId, CHAIN_A)).toEqual({
          local_market_value_uasset: null,
          chain_market_cap_uasset: null,
          market_cap_uasset: null,
        });
      }
    } finally {
      await world.pool.end();
    }
  });

  it('replaying a round is idempotent: recomputed values stay identical', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      await seedVerse(pool, {
        verseId: 7n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_C],
        normal: 2n * E18,
        supply: 400n * E18,
      });
      await seedVerse(pool, {
        verseId: 7n,
        chainId: CHAIN_C,
        stage: 'genesis',
        landed: [CHAIN_A, CHAIN_C],
        normal: 6n * E18,
        leverage: 4n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 7n, Q97));
      world.graphA.hours.push(hour(CHAIN_A, 7n, now - 60n));

      await world.run();
      const firstA = await marketRow(pool, 7n, CHAIN_A);
      const firstC = await marketRow(pool, 7n, CHAIN_C);

      const second = await world.run();
      expect(second).toEqual({ scanned: 1, written: 1, staleKept: 0 });
      expect(await marketRow(pool, 7n, CHAIN_A)).toEqual(firstA);
      expect(await marketRow(pool, 7n, CHAIN_C)).toEqual(firstC);
      expect(await dirtyState(pool)).toEqual([]);
    } finally {
      await world.pool.end();
    }
  });

  it('writes a candidate batch as one UPDATE and one upsert, and bills their row versions', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      // Verse 1 = 3 chain rows + 1 verse_totals upsert, verse 2 = 1 chain row + 1 upsert.
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        supply: 10n * E18,
      });
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_B,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        supply: 10n * E18,
      });
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_C,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        supply: 10n * E18,
      });
      await seedVerse(pool, {
        verseId: 2n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 1n * E18,
      });
      for (const [graph, chainId] of [
        [world.graphA, CHAIN_A],
        [world.graphB, CHAIN_B],
        [world.graphC, CHAIN_C],
      ] as const) {
        graph.pools.push(poolUAsset0(chainId, 1n, Q96));
      }
      world.graphA.hours.push(hour(CHAIN_A, 1n, now - 60n), hour(CHAIN_A, 2n, now - 60n));

      const charges: number[] = [];
      world.deps.pacer = {
        pace: async (rows: number) => {
          charges.push(rows);
        },
      };
      const spy = vi.spyOn(world.pool, 'query');

      const result = await world.run();

      expect(result).toEqual({ scanned: 2, written: 2, staleKept: 0 });
      const texts = spy.mock.calls.map((call) => String(call[0]));
      expect(texts.filter((text) => text.includes('UPDATE verse_metrics'))).toHaveLength(1);
      expect(texts.filter((text) => text.includes('INSERT INTO verse_totals'))).toHaveLength(1);
      // Two hour buckets are ingested first (one changed-row charge), then the
      // six price row versions are billed.
      expect(charges).toEqual([2, 6]);
      // The same read is the local volume write the rollup lane consumes.
      const { rows: buckets } = await pool.query<{ verse_id: string; volume_uasset: string }>(
        `SELECT verse_id::text AS verse_id, volume_uasset::text AS volume_uasset
         FROM verse_volume_hour ORDER BY verse_id`,
      );
      expect(buckets).toEqual([
        { verse_id: '1', volume_uasset: '0' },
        { verse_id: '2', volume_uasset: '0' },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('bills every row version of a large write batch', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      // 20 single-chain genesis verses: 20 metrics rows + 20 totals rows.
      for (let verseId = 1n; verseId <= 20n; verseId += 1n) {
        await seedVerse(pool, {
          verseId,
          chainId: CHAIN_A,
          stage: 'genesis',
          landed: [CHAIN_A],
          normal: 1n * E18,
        });
        world.graphA.hours.push(hour(CHAIN_A, verseId, now - 60n));
      }

      const charges: number[] = [];
      world.deps.pacer = {
        pace: async (rows: number) => {
          charges.push(rows);
        },
      };

      const result = await world.run();

      expect(result).toEqual({ scanned: 20, written: 20, staleKept: 0 });
      // The 20 ingested hour buckets bill first; the batch then bills all 40
      // price row versions. The shared pacer reserves the bill in bounded
      // slices, so a concurrent lane waits at most one slice, not the batch.
      expect(charges).toEqual([20, 40]);
    } finally {
      await world.pool.end();
    }
  });

  it('aligns the candidate window to the previous hour start, not a timestamp', async () => {
    const world = await setupWorld();
    try {
      await world.run();
      const now = BigInt(Math.floor(Date.now() / 1000));
      const hourStart = (now / 3600n) * 3600n;
      // The current-window read has no `until`; the history fills do.
      const windowReads = world.graphA.requests.filter(
        (request) =>
          request.query.includes('HourBuckets') &&
          !request.query.includes('hourStart_lt') &&
          BigInt(String(request.variables.since)) >= hourStart - 2n * 3600n,
      );
      expect(
        windowReads.some(
          (request) => BigInt(String(request.variables.since)) === hourStart - 3600n,
        ),
      ).toBe(true);
    } finally {
      await world.pool.end();
    }
  });

  it('reads and writes no bucket window in recompute mode', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const hourStart = (now / 3600n) * 3600n;
    const world = await setupWorld();
    try {
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 1n * E18,
      });
      world.graphA.hours.push(hour(CHAIN_A, 1n, now - 60n));
      const throughHour = (hourStart - 2n * 3600n).toString();
      await pool.query(
        `INSERT INTO hour_bucket_state (chain_id, through_hour) VALUES ($1, $2::bigint)`,
        [CHAIN_A, throughHour],
      );

      await runPriceLane({ ...world.deps, ingestHourBuckets: false });

      // The reader would return a bucket, so any request proves the gate failed.
      expect(world.graphA.requests.some((request) => request.query.includes('HourBuckets'))).toBe(
        false,
      );
      const { rows: buckets } = await pool.query<{ count: string }>(
        'SELECT count(*)::text AS count FROM verse_volume_hour',
      );
      expect(buckets[0]?.count).toBe('0');
      const { rows: cursor } = await pool.query<{ through_hour: string }>(
        'SELECT through_hour::text AS through_hour FROM hour_bucket_state WHERE chain_id = $1',
        [CHAIN_A],
      );
      expect(cursor[0]?.through_hour).toBe(throughHour);
    } finally {
      await world.pool.end();
    }
  });

  it('fills older hours once through the persisted cursor and advances it', async () => {
    const world = await setupWorld();
    try {
      const now = BigInt(Math.floor(Date.now() / 1000));
      const hourStart = (now / 3600n) * 3600n;
      const oldHour = hourStart - 20n * 3600n;
      await seedVerse(pool, {
        verseId: 3n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 1n * E18,
      });
      world.graphA.hours.push(hour(CHAIN_A, 3n, oldHour));

      await world.run();
      const { rows: buckets } = await pool.query<{ volume_uasset: string }>(
        `SELECT volume_uasset::text AS volume_uasset FROM verse_volume_hour
         WHERE verse_id = '3' AND chain_id = $1`,
        [CHAIN_A],
      );
      expect(buckets).toHaveLength(1);
      const { rows: cursor } = await pool.query<{ through_hour: string }>(
        'SELECT through_hour::text AS through_hour FROM hour_bucket_state WHERE chain_id = $1',
        [CHAIN_A],
      );
      expect(cursor[0]?.through_hour).toBeDefined();
      // One 6h chunk starting at the 25h floor: the cursor stops at the chunk
      // end and never jumps to the last completed hour across unfilled hours.
      expect(BigInt(cursor[0]!.through_hour)).toBe(oldHour);

      // The next round's history fill starts after the cursor, so the old
      // bucket's hour is no longer in any requested range.
      world.graphA.requests.length = 0;
      await world.run();
      const historyReads = world.graphA.requests.filter((request) =>
        request.query.includes('hourStart_lt'),
      );
      for (const request of historyReads) {
        expect(BigInt(String(request.variables.since))).toBeGreaterThan(oldHour);
      }
    } finally {
      await world.pool.end();
    }
  });

  it('retries a failed write batch verse by verse', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        supply: 10n * E18,
      });
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_B,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        supply: 10n * E18,
      });
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_C,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        supply: 10n * E18,
      });
      await seedVerse(pool, {
        verseId: 2n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 1n * E18,
      });
      for (const [graph, chainId] of [
        [world.graphA, CHAIN_A],
        [world.graphB, CHAIN_B],
        [world.graphC, CHAIN_C],
      ] as const) {
        graph.pools.push(poolUAsset0(chainId, 1n, Q96));
      }
      world.graphA.hours.push(hour(CHAIN_A, 1n, now - 60n), hour(CHAIN_A, 2n, now - 60n));

      const charges: number[] = [];
      world.deps.pacer = {
        pace: async (rows: number) => {
          charges.push(rows);
        },
      };
      const originalQuery = world.pool.query.bind(world.pool);
      let failedBatch = false;
      vi.spyOn(world.pool, 'query').mockImplementation(((text: string, params?: unknown[]) => {
        // The batched UPDATE carries 4 params per row version (16 for this
        // batch); the per-verse retry carries at most 10. Fail only the batch.
        if (!failedBatch && text.includes('UPDATE verse_metrics') && (params?.length ?? 0) > 10) {
          failedBatch = true;
          return Promise.reject(
            Object.assign(new Error('invalid input syntax for type numeric'), { code: '22P02' }),
          );
        }
        return originalQuery(text as never, params as never);
      }) as typeof world.pool.query);

      const result = await world.run();

      expect(failedBatch).toBe(true);
      expect(result).toEqual({ scanned: 2, written: 2, staleKept: 0 });
      expect(charges).toEqual([2, 4, 2]);
    } finally {
      await world.pool.end();
    }
  });

  it('aborts the round instead of per-verse retries when the pool is unreachable', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        supply: 10n * E18,
      });
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_B,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        supply: 10n * E18,
      });
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_C,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        supply: 10n * E18,
      });
      await seedVerse(pool, {
        verseId: 2n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 1n * E18,
      });
      for (const [graph, chainId] of [
        [world.graphA, CHAIN_A],
        [world.graphB, CHAIN_B],
        [world.graphC, CHAIN_C],
      ] as const) {
        graph.pools.push(poolUAsset0(chainId, 1n, Q96));
      }
      world.graphA.hours.push(hour(CHAIN_A, 1n, now - 60n), hour(CHAIN_A, 2n, now - 60n));

      const originalQuery = world.pool.query.bind(world.pool);
      let batchAttempts = 0;
      vi.spyOn(world.pool, 'query').mockImplementation(((text: string, params?: unknown[]) => {
        // The batched UPDATE carries 4 params per row version; a per-verse
        // retry carries 4.
        if (String(text).includes('UPDATE verse_metrics') && (params?.length ?? 0) > 10) {
          batchAttempts += 1;
          return Promise.reject(
            Object.assign(new Error('Connection terminated unexpectedly'), { code: 'ECONNRESET' }),
          );
        }
        return originalQuery(text as never, params as never);
      }) as typeof world.pool.query);

      await expect(world.run()).rejects.toThrow('Connection terminated unexpectedly');
      expect(batchAttempts).toBe(1);
    } finally {
      await world.pool.end();
    }
  });

  it('aborts the round when a mid-round flush fails instead of settling the batch', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 1n * E18,
      });
      await seedVerse(pool, {
        verseId: 2n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 1n * E18,
      });
      world.graphA.hours.push(hour(CHAIN_A, 1n, now - 60n), hour(CHAIN_A, 2n, now - 60n));

      const originalQuery = world.pool.query.bind(world.pool);
      let batches = 0;
      vi.spyOn(world.pool, 'query').mockImplementation(((text: string, params?: unknown[]) => {
        if (String(text).includes('UPDATE verse_metrics')) {
          batches += 1;
          if (batches === 2) {
            return Promise.reject(
              Object.assign(new Error('canceling statement due to statement timeout'), {
                code: '57014',
              }),
            );
          }
        }
        return originalQuery(text as never, params as never);
      }) as typeof world.pool.query);

      // One verse per batch: the second flush fails after the loop has already
      // marked both verses' outcomes null. The throw must escape the per-verse
      // catch and abort before settlement can clear their dirty rows.
      await expect(runPriceLane({ ...world.deps, writeBatchSize: 1 })).rejects.toThrow(
        'statement timeout',
      );
      expect(batches).toBe(2);
    } finally {
      await world.pool.end();
    }
  });

  it('drains dirty past one batch inside a round when a drain budget is given', async () => {
    const world = await setupWorld();
    try {
      // 600 due rows with no verse_metrics row: each take is "vacuously done"
      // and cleared, so the test observes the drain itself, not the writes.
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         SELECT $1::int, g, 'price', 0, now() FROM generate_series(1000, 1599) AS g`,
        [CHAIN_A],
      );

      // No budget (the /recompute path): exactly one batch leaves the rest queued.
      expect(await world.run()).toEqual({ scanned: 500, written: 0, staleKept: 0 });
      expect(await dirtyState(pool)).toHaveLength(100);

      // With a budget (the timed lane): the round keeps taking batches until
      // the queue is empty (short batch) instead of stopping at 500 rows.
      const drained = await runPriceLane({ ...world.deps, drainBudgetMs: 60_000 });
      expect(drained).toEqual({ scanned: 100, written: 0, staleKept: 0 });
      expect(await dirtyState(pool)).toEqual([]);
    } finally {
      await world.pool.end();
    }
  });

  it('treats sqrtPriceX96 = 0 as an unpriced verse instead of a poison row', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      // sqrtPriceX96 = 0 is "no price yet", not "price zero": the reciprocal
      // branch would divide by zero every round until the retry cap. The verse
      // must price as missing and leave the queue.
      await seedVerse(pool, {
        verseId: 25n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        supply: 5n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 25n, 0n));
      await seedDirty(pool, CHAIN_A, 25n);
      // Verse 26 shares the round and must still be written.
      await seedVerse(pool, {
        verseId: 26n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        supply: 5n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 26n, Q96));
      world.graphA.hours.push(hour(CHAIN_A, 26n, now - 60n));

      const result = await world.run();
      // Verse 25 has no readable chain (sqrt 0 prices as missing): skipped.
      expect(result).toEqual({ scanned: 2, written: 1, staleKept: 1 });

      expect(await marketRow(pool, 26n, CHAIN_A)).toMatchObject({
        market_cap_uasset: (5n * E18).toString(),
      });
      expect(await marketRow(pool, 25n, CHAIN_A)).toEqual({
        local_market_value_uasset: null,
        chain_market_cap_uasset: null,
        market_cap_uasset: null,
      });
      // The dirty row cleared: this is a conclusion, not a failure to retry.
      expect(await dirtyState(pool)).toEqual([]);
    } finally {
      await world.pool.end();
    }
  });

  it('keeps a transiently unreadable dirty row for the next tick', async () => {
    const world = await setupWorld();
    try {
      // Locked, but the main pool has not been indexed yet: a retryable read,
      // so the one-shot dirty nudge must survive the round.
      await seedVerse(pool, {
        verseId: 29n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        supply: 5n * E18,
      });
      await seedDirty(pool, CHAIN_A, 29n);

      const result = await world.run();
      expect(result).toEqual({ scanned: 1, written: 0, staleKept: 1 });

      const rows = await dirtyState(pool);
      expect(rows).toHaveLength(1);
      expect(rows[0]?.attempts).toBe(1);
      expect(rows[0]?.last_error).toContain('transient');
      expect(await marketRow(pool, 29n, CHAIN_A)).toEqual({
        local_market_value_uasset: null,
        chain_market_cap_uasset: null,
        market_cap_uasset: null,
      });
    } finally {
      await world.pool.end();
    }
  });

  it('keeps a dirty row invalidated after the settle snapshot', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      await seedVerse(pool, {
        verseId: 28n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        supply: 5n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 28n, Q96));
      world.graphA.hours.push(hour(CHAIN_A, 28n, now - 60n));
      await seedDirty(pool, CHAIN_A, 28n);

      const fetchMainPools = world.deps.reader.fetchMainPools.bind(world.deps.reader);
      world.deps.reader.fetchMainPools = async (chainId, verseIds) => {
        // A new upstream invalidation lands while the batch is reading.
        await world.deps.dirty.invalidateDirty([{ chainId: CHAIN_A, verseId: 28n, lane: 'price' }]);
        return fetchMainPools(chainId, verseIds);
      };

      const result = await world.run();
      expect(result).toEqual({ scanned: 1, written: 1, staleKept: 0 });
      expect(await marketRow(pool, 28n, CHAIN_A)).toMatchObject({
        market_cap_uasset: (5n * E18).toString(),
      });
      // The write is current, but the row was re-invalidated after the settle
      // stamp: a later tick must recompute, so the row survives the clear.
      expect(await dirtyState(pool)).toHaveLength(1);
    } finally {
      await world.pool.end();
    }
  });

  it('reads the uAsset decimal scale from config instead of assuming 18', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      await seedVerse(pool, {
        verseId: 30n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        supply: 5n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 30n, Q96));
      world.graphA.hours.push(hour(CHAIN_A, 30n, now - 60n));

      // A 6-decimal UUSD entry: raw price 1 and memecoin on currency1 gives
      // 5e18 uAsset base units (6 decimals), normalized to the E18 column as
      // 5e30. A formula assuming 18 decimals would report 5e18; a decU/decM
      // ratio would report 5e6 — both wrong for a 6-decimal raise asset.
      const sixDecimals = {
        ...world.deps.config,
        treasuryWhitelist: {
          ...world.deps.config.treasuryWhitelist,
          [CHAIN_A]: world.deps.config.treasuryWhitelist[CHAIN_A]!.map((entry) => ({
            ...entry,
            decimals: 6,
          })),
        },
      };
      const result = await runPriceLane({ ...world.deps, config: sixDecimals });
      expect(result).toEqual({ scanned: 1, written: 1, staleKept: 0 });
      expect(await marketRow(pool, 30n, CHAIN_A)).toEqual({
        local_market_value_uasset: (5n * 10n ** 30n).toString(),
        chain_market_cap_uasset: (5n * 10n ** 30n).toString(),
        market_cap_uasset: (5n * 10n ** 30n).toString(),
      });
    } finally {
      await world.pool.end();
    }
  });

  it('shrinks the stored complete sum to the readable chains when a landed chain read fails', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      // Verse 40 landed on A+B and already holds a complete sum (220) from an
      // earlier round. B's Graph is down: the round publishes A's readable
      // contribution (400 supply at Q97 → 100) as the partial sum — the verse
      // never leaves the ranking and never shows null.
      await seedVerse(pool, {
        verseId: 40n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B],
        normal: 5n * E18,
        supply: 400n * E18,
      });
      await seedVerse(pool, {
        verseId: 40n,
        chainId: CHAIN_B,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B],
        leverage: 5n * E18,
        supply: 25n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 40n, Q97));
      world.graphA.hours.push(hour(CHAIN_A, 40n, now - 60n));
      const stored: StoredMarket = {
        local: 110n * E18,
        chainCap: 110n * E18,
        marketCap: 220n * E18,
      };
      await seedStoredMarket(pool, 40n, CHAIN_A, stored);
      await seedStoredMarket(pool, 40n, CHAIN_B, stored);

      world.graphB.failing = true;
      const result = await world.run();
      expect(result).toEqual({ scanned: 1, written: 1, staleKept: 0 });

      expect(await marketRow(pool, 40n, CHAIN_A)).toEqual({
        local_market_value_uasset: (100n * E18).toString(),
        chain_market_cap_uasset: (100n * E18).toString(),
        market_cap_uasset: (100n * E18).toString(),
      });
      // B's own columns reflect this round's unreadable state (null, not a
      // stale copy), while the verse-level total is A's partial sum.
      expect(await marketRow(pool, 40n, CHAIN_B)).toEqual({
        local_market_value_uasset: null,
        chain_market_cap_uasset: null,
        market_cap_uasset: (100n * E18).toString(),
      });
      expect(await dirtyState(pool)).toEqual([]);
    } finally {
      await world.pool.end();
    }
  });

  it("publishes the readable chain's sum on a first computation with one chain down", async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      // Verse 41 landed on A+B and has never been computed: A is readable,
      // B's Graph is down. A's contribution (400 at Q97 → 100) is published —
      // a cold-start verse enters the ranking on its first readable round.
      await seedVerse(pool, {
        verseId: 41n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B],
        normal: 5n * E18,
        supply: 400n * E18,
      });
      await seedVerse(pool, {
        verseId: 41n,
        chainId: CHAIN_B,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B],
        leverage: 5n * E18,
        supply: 25n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 41n, Q97));
      world.graphA.hours.push(hour(CHAIN_A, 41n, now - 60n));

      world.graphB.failing = true;
      const result = await world.run();
      expect(result).toEqual({ scanned: 1, written: 1, staleKept: 0 });

      expect(await marketRow(pool, 41n, CHAIN_A)).toEqual({
        local_market_value_uasset: (100n * E18).toString(),
        chain_market_cap_uasset: (100n * E18).toString(),
        market_cap_uasset: (100n * E18).toString(),
      });
      expect(await marketRow(pool, 41n, CHAIN_B)).toEqual({
        local_market_value_uasset: null,
        chain_market_cap_uasset: null,
        market_cap_uasset: (100n * E18).toString(),
      });
    } finally {
      await world.pool.end();
    }
  });

  it('refreshes every landed row when all chains are readable', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      // Verse 42 holds an outdated stored sum; with both chains readable the
      // round replaces it everywhere instead of keeping it.
      await seedVerse(pool, {
        verseId: 42n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B],
        normal: 5n * E18,
        supply: 400n * E18,
      });
      await seedVerse(pool, {
        verseId: 42n,
        chainId: CHAIN_B,
        stage: 'genesis',
        landed: [CHAIN_A, CHAIN_B],
        normal: 6n * E18,
        leverage: 4n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 42n, Q97));
      world.graphA.hours.push(hour(CHAIN_A, 42n, now - 60n));
      const staleStored: StoredMarket = {
        local: 999n * E18,
        chainCap: 999n * E18,
        marketCap: 999n * E18,
      };
      await seedStoredMarket(pool, 42n, CHAIN_A, staleStored);
      await seedStoredMarket(pool, 42n, CHAIN_B, staleStored);

      const result = await world.run();
      expect(result).toEqual({ scanned: 1, written: 1, staleKept: 0 });

      const expectedCap = ((1_322n * E18) / 10n).toString(); // A: 100, B: (6+40) × 7/10 = 32.2
      expect(await marketRow(pool, 42n, CHAIN_A)).toEqual({
        local_market_value_uasset: (100n * E18).toString(),
        chain_market_cap_uasset: (100n * E18).toString(),
        market_cap_uasset: expectedCap,
      });
      expect(await marketRow(pool, 42n, CHAIN_B)).toEqual({
        local_market_value_uasset: null,
        chain_market_cap_uasset: ((322n * E18) / 10n).toString(),
        market_cap_uasset: expectedCap,
      });
      expect(await updatedAtOf(pool, 42n, CHAIN_A)).not.toBe(OLD_UPDATED_AT);
    } finally {
      await world.pool.end();
    }
  });

  it('a genesis chain whose leveraged principal is still unknown contributes nothing — the interest never stands in', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      // Verse 60: A locked and priced (100); B is genesis with leveraged interest but
      // no stored principal yet (the debt is unknown). B
      // contributes nothing and A's value is published alone.
      await seedVerse(pool, {
        verseId: 60n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B],
        normal: 5n * E18,
        supply: 400n * E18,
      });
      await seedVerse(pool, {
        verseId: 60n,
        chainId: CHAIN_B,
        stage: 'genesis',
        landed: [CHAIN_A, CHAIN_B],
        normal: 6n * E18,
        leverage: 4n * E18,
        debt: null,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 60n, Q97));
      world.graphA.hours.push(hour(CHAIN_A, 60n, now - 60n));

      // Verse 61: the same genesis row alone — no readable chain, nothing published
      // (the interest-based 7e18 is not written as a stand-in).
      await seedVerse(pool, {
        verseId: 61n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 6n * E18,
        leverage: 4n * E18,
        debt: null,
      });
      await seedDirty(pool, CHAIN_A, 61n);

      // Verse 62: no leveraged interest and no stored principal — nothing was
      // borrowed, so the unknown debt is exactly 0: 6 × 7/10 = 4.2.
      await seedVerse(pool, {
        verseId: 62n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 6n * E18,
        debt: null,
      });
      await seedDirty(pool, CHAIN_A, 62n);

      const result = await world.run();
      expect(result).toEqual({ scanned: 3, written: 2, staleKept: 1 });

      expect(await marketRow(pool, 60n, CHAIN_A)).toEqual({
        local_market_value_uasset: (100n * E18).toString(),
        chain_market_cap_uasset: (100n * E18).toString(),
        market_cap_uasset: (100n * E18).toString(),
      });
      expect(await marketRow(pool, 60n, CHAIN_B)).toEqual({
        local_market_value_uasset: null,
        chain_market_cap_uasset: null,
        market_cap_uasset: (100n * E18).toString(),
      });
      expect(await marketRow(pool, 61n, CHAIN_A)).toEqual({
        local_market_value_uasset: null,
        chain_market_cap_uasset: null,
        market_cap_uasset: null,
      });
      expect(await marketRow(pool, 62n, CHAIN_A)).toEqual({
        local_market_value_uasset: null,
        chain_market_cap_uasset: ((42n * E18) / 10n).toString(),
        market_cap_uasset: ((42n * E18) / 10n).toString(),
      });
    } finally {
      await world.pool.end();
    }
  });

  it('a partially readable verse publishes its partial sum beside a fully readable verse', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      // Verse 50 lives only on A: readable, so it refreshes. Verse 51 also
      // landed on B, whose Graph is down: its total shrinks to A's readable
      // contribution — published, not kept stale, not nulled.
      await seedVerse(pool, {
        verseId: 50n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        normal: 5n * E18,
        supply: 400n * E18,
      });
      await seedVerse(pool, {
        verseId: 51n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B],
        normal: 5n * E18,
        supply: 400n * E18,
      });
      await seedVerse(pool, {
        verseId: 51n,
        chainId: CHAIN_B,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B],
        leverage: 5n * E18,
        supply: 25n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 50n, Q97), poolUAsset0(CHAIN_A, 51n, Q97));
      world.graphA.hours.push(hour(CHAIN_A, 50n, now - 60n), hour(CHAIN_A, 51n, now - 60n));
      const stored50: StoredMarket = {
        local: 500n * E18,
        chainCap: 500n * E18,
        marketCap: 500n * E18,
      };
      const stored51: StoredMarket = {
        local: 600n * E18,
        chainCap: 600n * E18,
        marketCap: 700n * E18,
      };
      await seedStoredMarket(pool, 50n, CHAIN_A, stored50);
      await seedStoredMarket(pool, 51n, CHAIN_A, stored51);
      await seedStoredMarket(pool, 51n, CHAIN_B, stored51);

      world.graphB.failing = true;
      const result = await world.run();
      expect(result).toEqual({ scanned: 2, written: 2, staleKept: 0 });

      expect(await marketRow(pool, 50n, CHAIN_A)).toEqual({
        local_market_value_uasset: (100n * E18).toString(),
        chain_market_cap_uasset: (100n * E18).toString(),
        market_cap_uasset: (100n * E18).toString(),
      });
      expect(await marketRow(pool, 51n, CHAIN_A)).toEqual({
        local_market_value_uasset: (100n * E18).toString(),
        chain_market_cap_uasset: (100n * E18).toString(),
        market_cap_uasset: (100n * E18).toString(),
      });
      expect(await marketRow(pool, 51n, CHAIN_B)).toEqual({
        local_market_value_uasset: null,
        chain_market_cap_uasset: null,
        market_cap_uasset: (100n * E18).toString(),
      });
    } finally {
      await world.pool.end();
    }
  });
});

afterEach(async () => {
  await Promise.all(openServers.splice(0).map((server) => server.close()));
});

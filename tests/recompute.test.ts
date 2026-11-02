// Recompute endpoint contract: token auth, strict JSON body, loopback-only
// listener, and insert-if-missing — a newly registered verse must exist with a
// non-null market_cap_uasset after one call, identically after two. The
// endpoint drives the REAL structure and price lanes over a fake Graph port
// (node:http on 127.0.0.1) and real Postgres rows, so the write path tested
// here is the same one the timed lanes use. Money values round-trip as strings
// until asserted.
import { createServer, type Server } from 'node:http';
import { fileURLToPath } from 'node:url';

import { pino } from 'pino';
import { Pool } from 'pg';
import { runner } from 'node-pg-migrate';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import { loadConfig } from '../src/config.ts';
import { createDirtyStore } from '../src/ingest/dirty.ts';
import { createGraphReader, type GraphReader } from '../src/ingest/graph.ts';
import { createWatermarkStore } from '../src/ingest/watermark.ts';
import { createRecomputeServer, type RecomputeDeps } from '../src/recompute.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';
const CHAIN_A = 421614;
const UUSD = '0x2f5aeebad7a7273d48fc1418bfdf61a3b0966d44';
const RECOMPUTE_TOKEN = 'test-recompute-token';
const E18 = 10n ** 18n;
const silentLogger = pino({ enabled: false });

// ---------------------------------------------------------------------------
// Fake Graph port: readiness probe + by-id read, nothing else
// ---------------------------------------------------------------------------

type FakeVerse = {
  id: string;
  chainId: number;
  verseId: string;
  uAsset: string;
  stage: string;
  flashGenesis: boolean;
  totalGenesisFunds: string;
  totalLeveragedInterest: string;
  totalPreorderFunds: string;
  participantCount: number;
  endTime: string;
  unlockTime: string;
  registeredAtTimestamp: string;
  omnichainIds: string[];
  lastActivityAt: string;
};

function fakeVerse(p: {
  verseId: bigint;
  ts: bigint;
  normal?: bigint;
  leverage?: bigint;
  holders?: number;
  stage?: string;
}): FakeVerse {
  return {
    id: `${CHAIN_A}-${p.verseId.toString()}`,
    chainId: CHAIN_A,
    verseId: p.verseId.toString(),
    uAsset: UUSD,
    stage: p.stage ?? 'genesis',
    flashGenesis: false,
    totalGenesisFunds: (p.normal ?? 0n).toString(),
    totalLeveragedInterest: (p.leverage ?? 0n).toString(),
    totalPreorderFunds: '0',
    participantCount: p.holders ?? 0,
    endTime: (p.ts + 100_000n).toString(),
    unlockTime: (p.ts + 200_000n).toString(),
    registeredAtTimestamp: (p.ts - 1_000n).toString(),
    omnichainIds: [CHAIN_A.toString()],
    lastActivityAt: p.ts.toString(),
  };
}

class FakeGraph {
  readonly url: string;
  readonly queries: string[] = [];
  rows: FakeVerse[] = [];

  private readonly server: Server;

  private constructor(server: Server, url: string) {
    this.server = server;
    this.url = url;
  }

  static async start(): Promise<FakeGraph> {
    let graph: FakeGraph | undefined;
    const server = createServer((req, res) => {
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
        target.queries.push(body.query);
        const variables = body.variables ?? {};
        let payload: unknown;
        if (body.query.includes('IndexerReadiness')) {
          const top = [...target.rows].sort(
            (a, b) => (BigInt(a.lastActivityAt) < BigInt(b.lastActivityAt) ? 1 : -1),
          )[0];
          payload = {
            data: { verses: top === undefined ? [] : [{ lastActivityAt: top.lastActivityAt }] },
          };
        } else if (body.query.includes('verseId_in')) {
          const wanted = (variables.ids as string[]).map((id) => BigInt(id));
          payload = {
            data: {
              verses: target.rows.filter((row) => wanted.some((id) => id === BigInt(row.verseId))),
              _meta: { block: { number: '777' } },
            },
          };
        } else {
          payload = { errors: [{ message: `fake graph: unexpected query ${body.query}` }] };
        }
        res.setHeader('content-type', 'application/json');
        res.end(JSON.stringify(payload));
      });
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const address = server.address();
    if (address === null || typeof address === 'string') {
      throw new Error('fake graph port did not return an ephemeral port');
    }
    graph = new FakeGraph(server, `http://127.0.0.1:${address.port}/graphql`);
    return graph;
  }

  async close(): Promise<void> {
    await new Promise<void>((resolve, reject) =>
      this.server.close((error) => (error === undefined ? resolve() : reject(error))),
    );
  }
}

// ---------------------------------------------------------------------------
// World assembly
// ---------------------------------------------------------------------------

type WorldOptions = {
  /** RECOMPUTE_TIMEOUT_MS for this world (default 10 s). */
  timeoutMs?: number;
  /** Model a slow lane: delay the by-id structure read for one verse. */
  slowRead?: { verseId: bigint; ms: number };
};

type World = {
  deps: RecomputeDeps;
  pool: Pool;
  graph: FakeGraph;
  server: ReturnType<typeof createRecomputeServer>;
  url: string;
  post: (body: unknown, token?: string) => Promise<Response>;
};

const worlds: World[] = [];
let migrationPool: Pool;

async function setupWorld(rows: FakeVerse[] = [], options: WorldOptions = {}): Promise<World> {
  const graph = await FakeGraph.start();
  graph.rows = rows;
  const pool = new Pool({ connectionString: databaseUrl });
  const config = loadConfig({
    DATABASE_URL: databaseUrl,
    RECOMPUTE_TOKEN,
    RECOMPUTE_TIMEOUT_MS: String(options.timeoutMs ?? 10_000),
    SUBGRAPH_URL_421614: graph.url,
    SUBGRAPH_URL_84532: graph.url,
    SUBGRAPH_URL_11155111: graph.url,
  });
  const baseReader = createGraphReader(config);
  const slow = options.slowRead;
  const structureReader: GraphReader =
    slow === undefined
      ? baseReader
      : {
          ...baseReader,
          async fetchVersesByIds(chainId: number, verseIds: readonly bigint[]) {
            if (verseIds.some((id) => id === slow.verseId)) {
              await new Promise<void>((resolve) => setTimeout(resolve, slow.ms));
            }
            return baseReader.fetchVersesByIds(chainId, verseIds);
          },
        };
  const deps: RecomputeDeps = {
    config,
    pool,
    structure: {
      reader: structureReader,
      watermark: createWatermarkStore(pool),
      dirty: createDirtyStore(pool),
      ports: {
        readThresholds: async () => new Map([[UUSD, 20n * E18]]),
        readTotalSupplies: async () => new Map(),
        readUAssetDecimals: async () => new Map(),
      },
    },
    priceReader: {
      fetchActiveVerseIds: async () => [],
      fetchMainPools: async () => new Map(),
    },
    logger: silentLogger,
  };
  const server = createRecomputeServer(deps);
  const port = await server.start(0);
  const url = `http://127.0.0.1:${port}/recompute`;
  const post = (body: unknown, token = RECOMPUTE_TOKEN): Promise<Response> =>
    fetch(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-recompute-token': token },
      body: typeof body === 'string' ? body : JSON.stringify(body),
    });
  const world = { deps, pool, graph, server, url, post };
  worlds.push(world);
  return world;
}

type MetricsRow = {
  verse_id: string;
  chain_id: number;
  stage: string;
  raise_asset: string;
  genesis_raised: string;
  leverage_interest: string;
  size_uasset: string;
  progress_sort: string | null;
  market_cap_uasset: string | null;
  local_holders: number | null;
  created_at: Date | null;
};

async function metricsRow(
  pool: Pool,
  verseId: bigint,
  chainId = CHAIN_A,
): Promise<MetricsRow | undefined> {
  const { rows } = await pool.query<MetricsRow>(
    `SELECT m.verse_id::text AS verse_id, m.chain_id, m.stage, t.raise_asset,
            m.genesis_raised::text AS genesis_raised,
            m.leverage_interest::text AS leverage_interest,
            t.size_uasset::text AS size_uasset,
            m.progress_sort::text AS progress_sort,
            t.market_cap_uasset::text AS market_cap_uasset,
            m.local_holders, m.created_at
     FROM verse_metrics m
     LEFT JOIN verse_totals t ON t.verse_id = m.verse_id
     WHERE m.verse_id = $1::numeric AND m.chain_id = $2`,
    [verseId.toString(), chainId],
  );
  return rows[0];
}

/** Poll until the structure and price writers have both landed the row. */
async function waitForRow(
  pool: Pool,
  verseId: bigint,
  deadlineMs = 2000,
): Promise<MetricsRow | undefined> {
  const deadline = Date.now() + deadlineMs;
  while (Date.now() < deadline) {
    const row = await metricsRow(pool, verseId);
    if (row !== undefined && row.market_cap_uasset !== null) return row;
    await new Promise<void>((resolve) => setTimeout(resolve, 25));
  }
  return metricsRow(pool, verseId);
}

async function rowCount(pool: Pool): Promise<number> {
  const { rows } = await pool.query<{ count: string }>(
    'SELECT count(*)::text AS count FROM verse_metrics',
  );
  return Number(rows[0]?.count ?? '0');
}

async function dirtyCount(pool: Pool): Promise<number> {
  const { rows } = await pool.query<{ count: string }>('SELECT count(*)::text AS count FROM dirty');
  return Number(rows[0]?.count ?? '0');
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe.skipIf(databaseUrl === '')('recompute endpoint', () => {
  beforeAll(async () => {
    migrationPool = new Pool({ connectionString: databaseUrl });
    await runner({
      databaseUrl,
      dir: fileURLToPath(new URL('../migrations', import.meta.url)),
      direction: 'up',
      migrationsTable: 'pgmigrations',
      log: () => {},
    });
  });

  beforeEach(async () => {
    await migrationPool.query(
      'TRUNCATE verse_metrics, verse_totals, sync_state, threshold_state, dirty, service_heartbeat',
    );
  });

  afterEach(async () => {
    for (const world of worlds.splice(0)) {
      await world.server.close();
      await world.graph.close();
      await world.pool.end();
    }
  });

  afterAll(async () => {
    await migrationPool.end();
  });

  it('inserts a missing verse row, then recomputes structure metrics and market cap', async () => {
    const world = await setupWorld([
      fakeVerse({ verseId: 7n, ts: 1_700_000_100n, normal: 10n * E18, leverage: 4n * E18, holders: 3 }),
    ]);

    const response = await world.post({ chainId: CHAIN_A, verseId: '7' });
    expect(response.status).toBe(200);
    expect(await response.json()).toEqual({ ok: true });

    // The insert arm carries the identity columns: not an UPDATE-only path.
    const row = await metricsRow(world.pool, 7n);
    expect(row).toMatchObject({
      verse_id: '7',
      chain_id: CHAIN_A,
      stage: 'genesis',
      raise_asset: 'UUSD',
      genesis_raised: (10n * E18).toString(),
      leverage_interest: (4n * E18).toString(),
      size_uasset: (14n * E18).toString(), // normal + leverage, preorder excluded
      progress_sort: '50.000000', // max(10, 4) / 20 × 100
      local_holders: 3,
    });
    expect(row?.created_at?.getTime()).toBe(1_700_000_100 * 1000 - 1_000_000);
    // Genesis market cap = 0.7 × (normal + leverage), non-null on the first call.
    expect(row?.market_cap_uasset).toBe((9_800_000_000_000_000_000n).toString()); // 14e18 × 7/10

    // Targeted: the recompute path never walks the chain's change stream —
    // the timed structure lane owns that watermark.
    expect(world.graph.queries.some((query) => query.includes('lastActivityAt_gte'))).toBe(false);
    // The structure and price queue entries were consumed; first sight also
    // leaves one dirty(treasury) row for the worker's treasury drain.
    expect(await dirtyCount(world.pool)).toBe(1);
    const remainingDirty = await world.pool.query<{ lane: string }>('SELECT lane FROM dirty');
    expect(remainingDirty.rows.map((row) => row.lane)).toEqual(['treasury']);
  });

  it('rejects a wrong or missing token with 401 and writes nothing', async () => {
    const world = await setupWorld([fakeVerse({ verseId: 7n, ts: 1_700_000_100n, normal: E18 })]);

    const wrong = await world.post({ chainId: CHAIN_A, verseId: '7' }, 'not-the-token');
    expect(wrong.status).toBe(401);
    expect(await wrong.json()).toEqual({ ok: false, error: 'unauthorized' });

    const missing = await fetch(world.url, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ chainId: CHAIN_A, verseId: '7' }),
    });
    expect(missing.status).toBe(401);

    expect(await rowCount(world.pool)).toBe(0);
    expect(world.graph.queries).toEqual([]);
  });

  it('is idempotent: a repeated call yields the same row values and no duplicate row', async () => {
    const world = await setupWorld([
      fakeVerse({ verseId: 7n, ts: 1_700_000_100n, normal: 10n * E18, leverage: 4n * E18, holders: 3 }),
    ]);

    expect((await world.post({ chainId: CHAIN_A, verseId: '7' })).status).toBe(200);
    const first = await metricsRow(world.pool, 7n);
    expect((await world.post({ chainId: CHAIN_A, verseId: '7' })).status).toBe(200);
    const second = await metricsRow(world.pool, 7n);

    expect(second).toEqual(first);
    expect(await rowCount(world.pool)).toBe(1);
    // The idempotent replay re-enqueues the treasury request but never adds a
    // second row for the same (chain, verse, lane).
    expect(await dirtyCount(world.pool)).toBe(1);
  });

  it('answers malformed JSON with 400', async () => {
    const world = await setupWorld([fakeVerse({ verseId: 7n, ts: 1_700_000_100n })]);

    const response = await world.post('{"chainId": 421614, "verseId": ');
    expect(response.status).toBe(400);
    expect(await response.json()).toEqual({ ok: false, error: 'invalid JSON body' });
    expect(await rowCount(world.pool)).toBe(0);
  });

  it('answers a missing or ill-typed body field with 400', async () => {
    const world = await setupWorld([fakeVerse({ verseId: 7n, ts: 1_700_000_100n })]);

    for (const body of [
      {},
      { chainId: CHAIN_A },
      { verseId: '7' },
      // uint256 identifiers are strings on the wire: a JSON number may already
      // have lost precision before the handler sees it.
      { chainId: CHAIN_A, verseId: 7 },
      { chainId: CHAIN_A, verseId: '-1' },
      { chainId: '421614', verseId: '7' },
    ]) {
      const response = await world.post(body);
      expect(response.status).toBe(400);
      expect(await response.json()).toMatchObject({ ok: false, error: 'invalid body' });
    }
    expect(await rowCount(world.pool)).toBe(0);
  });

  it('answers an unknown chain with 400', async () => {
    const world = await setupWorld([fakeVerse({ verseId: 7n, ts: 1_700_000_100n })]);

    const response = await world.post({ chainId: 1, verseId: '7' });
    expect(response.status).toBe(400);
    expect(await response.json()).toEqual({ ok: false, error: 'unknown chain 1' });
  });

  it('returns a structured error (not a crash) when the verse is not in the subgraph', async () => {
    const world = await setupWorld([]);

    const response = await world.post({ chainId: CHAIN_A, verseId: '99' });
    expect(response.status).toBe(502);
    expect(await response.json()).toMatchObject({ ok: false });

    // The handler is still alive for the next request.
    const again = await world.post({ chainId: CHAIN_A, verseId: '99' });
    expect(again.status).toBe(502);
  });

  it('names the expected verseId wire type in the 400 issues', async () => {
    const world = await setupWorld([fakeVerse({ verseId: 7n, ts: 1_700_000_100n })]);

    // A JSON number is rejected before it can be rounded (see the wire contract).
    const numeric = await world.post({ chainId: CHAIN_A, verseId: 7 });
    expect(numeric.status).toBe(400);
    const numericBody = (await numeric.json()) as { ok: boolean; issues: string[] };
    expect(numericBody.issues.join(' ')).toContain('decimal string');

    const missing = await world.post({ chainId: CHAIN_A });
    expect(missing.status).toBe(400);
    const missingBody = (await missing.json()) as { ok: boolean; issues: string[] };
    expect(missingBody.issues.join(' ')).toContain('decimal string');

    expect(await rowCount(world.pool)).toBe(0);
  });

  it('bounds a slow recompute with a 504 and stays usable afterwards', async () => {
    const world = await setupWorld(
      [
        fakeVerse({ verseId: 7n, ts: 1_700_000_100n, normal: 10n * E18 }),
        fakeVerse({ verseId: 8n, ts: 1_700_000_200n, normal: 3n * E18 }),
      ],
      { timeoutMs: 25, slowRead: { verseId: 7n, ms: 500 } },
    );

    const startedAt = Date.now();
    const timedOut = await world.post({ chainId: CHAIN_A, verseId: '7' });
    expect(timedOut.status).toBe(504);
    expect(await timedOut.json()).toEqual({ ok: false, error: 'timeout' });
    // Answered at the deadline, not when the slow lane eventually finishes.
    expect(Date.now() - startedAt).toBeLessThan(500);

    // Same server, same pool: the deadline must not wedge either.
    world.deps.config.recomputeTimeoutMs = 5_000;
    const next = await world.post({ chainId: CHAIN_A, verseId: '8' });
    expect(next.status).toBe(200);
    expect(await next.json()).toEqual({ ok: true });
    expect(await metricsRow(world.pool, 8n)).toMatchObject({
      size_uasset: (3n * E18).toString(),
      market_cap_uasset: (2_100_000_000_000_000_000n).toString(), // 3e18 × 7/10
    });

    // The abandoned run (no cancellation signal in the lanes) settles
    // idempotently; poll until both writers for verse 7 have landed, so
    // teardown never closes the pool under it.
    const settled = await waitForRow(world.pool, 7n);
    expect(settled).toMatchObject({
      size_uasset: (10n * E18).toString(),
      market_cap_uasset: (7n * E18).toString(),
    });
  });

  it('listens on 127.0.0.1 only', async () => {
    const world = await setupWorld();
    const address = world.server.address();
    expect(address).not.toBeNull();
    expect(address?.address).toBe('127.0.0.1');
    expect(address?.port).toBeGreaterThan(0);
  });
});

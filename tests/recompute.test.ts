// Recompute endpoint contract: token auth, strict JSON body, loopback-only
// listener, and insert-if-missing — a newly registered verse must exist with a
// non-null market_cap_uasset after one call, identically after two. The
// endpoint drives the REAL structure and price lanes over a fake Graph port
// (node:http on 127.0.0.1) and real Postgres rows, so the write path tested
// here is the same one the timed lanes use. Money values round-trip as strings
// until asserted.
import { createServer, type Server } from 'node:http';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

import { pino } from 'pino';
import { Pool } from 'pg';
import { runner } from 'node-pg-migrate';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';

import { loadConfig } from '../src/config.ts';
import { createDirtyStore, type DirtyRow, type DirtyStore } from '../src/ingest/dirty.ts';
import { createGraphReader, type GraphReader } from '../src/ingest/graph.ts';
import { createWatermarkStore } from '../src/ingest/watermark.ts';
import {
  createRecomputeServer,
  RECOMPUTE_PORT,
  scopedDirtyStore,
  type RecomputeDeps,
} from '../src/recompute.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';
const CHAIN_A = 421614;
// Follow config/chains.json (loadConfig reads the same file) so fixtures never drift from it.
const UUSD = (
  JSON.parse(readFileSync(new URL('../config/chains.json', import.meta.url), 'utf8')) as {
    chains: Record<string, { treasuryWhitelist: { symbol: string; address: string }[] }>;
  }
).chains[String(CHAIN_A)].treasuryWhitelist
  .find((t) => t.symbol === 'UUSD')!
  .address.toLowerCase();
const RECOMPUTE_TOKEN = 'test-recompute-token';
const E18 = 10n ** 18n;
const silentLogger = pino({ enabled: false });

describe('RECOMPUTE_PORT', () => {
  it('pins the loopback endpoint port at 4176', () => {
    expect(RECOMPUTE_PORT).toBe(4176);
  });
});

describe('scopedDirtyStore', () => {
  const targetRow: DirtyRow = {
    chainId: CHAIN_A,
    verseId: 7n,
    lane: 'structure',
    attempts: 2,
    nextAttemptAt: new Date(1_000),
    lastError: 'prior failure',
  };

  function mockBase(overrides: Partial<DirtyStore> = {}) {
    const takeDirty = vi.fn<DirtyStore['takeDirty']>(async () => []);
    const getDirty = vi.fn<NonNullable<DirtyStore['getDirty']>>(async () => targetRow);
    const base: DirtyStore = {
      enqueueDirty: vi.fn(async () => {}),
      takeDirty,
      getDirty,
      markDirtyFailed: vi.fn(async () => {}),
      clearDirty: vi.fn(async () => {}),
      invalidateDirty: vi.fn(async () => 0),
      ...overrides,
    };
    return { base, takeDirty, getDirty };
  }

  it('returns [] for a non-positive limit without querying the backing store', async () => {
    const { base, takeDirty, getDirty } = mockBase();
    const scoped = scopedDirtyStore(base, CHAIN_A, 7n);
    expect(await scoped.takeDirty('structure', 0)).toEqual([]);
    expect(await scoped.takeDirty('structure', -1)).toEqual([]);
    expect(getDirty).not.toHaveBeenCalled();
    expect(takeDirty).not.toHaveBeenCalled();
  });

  it('uses getDirty for the target primary key and preserves retry state', async () => {
    const { base, takeDirty, getDirty } = mockBase();
    const scoped = scopedDirtyStore(base, CHAIN_A, 7n);
    expect(await scoped.takeDirty('structure', 500)).toEqual([targetRow]);
    expect(getDirty).toHaveBeenCalledWith(CHAIN_A, 7n, 'structure');
    expect(takeDirty).not.toHaveBeenCalled();
  });

  it('returns a forced row when getDirty returns null or the chain is excluded', async () => {
    const nullGetDirty = vi.fn<NonNullable<DirtyStore['getDirty']>>(async () => null);
    const { base, takeDirty } = mockBase({ getDirty: nullGetDirty });
    const scoped = scopedDirtyStore(base, CHAIN_A, 7n);
    const forced = {
      chainId: CHAIN_A,
      verseId: 7n,
      lane: 'structure' as const,
      attempts: 0,
      nextAttemptAt: new Date(0),
      lastError: null,
    };
    expect(await scoped.takeDirty('structure', 500)).toEqual([forced]);
    expect(nullGetDirty).toHaveBeenCalledTimes(1);
    expect(takeDirty).not.toHaveBeenCalled();

    const excludedMock = mockBase();
    const excluded = scopedDirtyStore(excludedMock.base, CHAIN_A, 7n);
    expect(await excluded.takeDirty('structure', 500, { excludeChainIds: [CHAIN_A] })).toEqual([
      forced,
    ]);
    expect(excludedMock.getDirty).not.toHaveBeenCalled();
    expect(excludedMock.takeDirty).not.toHaveBeenCalled();
  });

  it('falls back to takeDirty when getDirty is absent', async () => {
    const otherRow: DirtyRow = { ...targetRow, verseId: 99n };
    const takeDirty = vi.fn<DirtyStore['takeDirty']>(async () => [otherRow, targetRow]);
    const { base } = mockBase({ getDirty: undefined, takeDirty });
    const scoped = scopedDirtyStore(base, CHAIN_A, 7n);
    expect(await scoped.takeDirty('structure', 500)).toEqual([targetRow]);
    expect(takeDirty).toHaveBeenCalledWith('structure', 500, undefined);

    const miss = vi.fn<DirtyStore['takeDirty']>(async () => [otherRow]);
    const scopedMiss = scopedDirtyStore(
      mockBase({ getDirty: undefined, takeDirty: miss }).base,
      CHAIN_A,
      7n,
    );
    expect(await scopedMiss.takeDirty('structure', 500)).toEqual([
      {
        chainId: CHAIN_A,
        verseId: 7n,
        lane: 'structure',
        attempts: 0,
        nextAttemptAt: new Date(0),
        lastError: null,
      },
    ]);
  });
});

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
  totalCreditInterest: string;
  totalLeveragedDebt: string;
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
}): FakeVerse {
  return {
    id: `${CHAIN_A}-${p.verseId.toString()}`,
    chainId: CHAIN_A,
    verseId: p.verseId.toString(),
    uAsset: UUSD,
    stage: 'genesis',
    flashGenesis: false,
    totalGenesisFunds: (p.normal ?? 0n).toString(),
    totalLeveragedInterest: (p.leverage ?? 0n).toString(),
    totalCreditInterest: '0',
    totalLeveragedDebt: ((p.leverage ?? 0n) * 10n).toString(),
    totalPreorderFunds: '0',
    participantCount: p.holders ?? 0,
    endTime: (p.ts + 100_000n).toString(),
    unlockTime: (p.ts + 200_000n).toString(),
    registeredAtTimestamp: (p.ts - 1_000n).toString(),
    omnichainIds: [CHAIN_A.toString()],
    lastActivityAt: p.ts.toString(),
  };
}

/**
 * Answer only what the document asked for, as a real GraphQL server does. The
 * verses block of every reader document is a flat field list, so its identifiers
 * are exactly the fields a row may carry: a fixture key no document requests is
 * dropped, and a decoder that still reads it fails the way it would in production
 * (BigInt and list fields throw inside the reader; plain fields come back undefined).
 */
function pickRequested(query: string, row: FakeVerse): Partial<FakeVerse> {
  const block = /verses\([^)]*\)\s*\{([^}]*)\}/.exec(query);
  if (block === null) throw new Error('fake graph: the document selects no verses { ... } block');
  const requested = new Set(block[1]!.trim().split(/\s+/));
  return Object.fromEntries(Object.entries(row).filter(([key]) => requested.has(key)));
}

class FakeGraph {
  readonly url: string;
  readonly queries: string[] = [];
  rows: FakeVerse[] = [];
  /** Answer the readiness probe the way a subgraph without the field does. */
  probeError = false;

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
        if (body.query.includes('IndexerReadiness') && target.probeError) {
          payload = {
            errors: [{ message: 'Cannot query field `lastActivityAt` on type `Verse`' }],
          };
        } else if (body.query.includes('IndexerReadiness')) {
          const top = [...target.rows].sort((a, b) =>
            BigInt(a.lastActivityAt) < BigInt(b.lastActivityAt) ? 1 : -1,
          )[0];
          payload = {
            data: { verses: top === undefined ? [] : [{ lastActivityAt: top.lastActivityAt }] },
          };
        } else if (body.query.includes('verseId_in')) {
          const wanted = (variables.ids as string[]).map((id) => BigInt(id));
          payload = {
            data: {
              verses: target.rows
                .filter((row) => wanted.some((id) => id === BigInt(row.verseId)))
                .map((row) => pickRequested(body.query, row)),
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
      fetchHourBuckets: async () => [],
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
  deadlineMs = 10_000,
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
      advisoryLockMode: 'wait',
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
      fakeVerse({
        verseId: 7n,
        ts: 1_700_000_100n,
        normal: 10n * E18,
        leverage: 4n * E18,
        holders: 3,
      }),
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
      // Threshold-derived progress is published by the timed structure lane,
      // not this request path; a new row stays NULL until that lane covers it.
      progress_sort: null,
      local_holders: 3,
    });
    expect(row?.created_at?.getTime()).toBe(1_700_000_100 * 1000 - 1_000_000);
    // Genesis market cap = 0.7 × (normal + leveraged principal), non-null on the first call:
    // the 4 of interest borrows 40, so (10 + 40) × 7/10 = 35e18 — not the interest-based 9.8e18.
    expect(row?.market_cap_uasset).toBe(35_000_000_000_000_000_000n.toString());

    // Targeted: the recompute path never walks the chain's change stream —
    // the timed structure lane owns that watermark.
    expect(world.graph.queries.some((query) => query.includes('lastActivityAt_gte'))).toBe(false);
    // The structure and price queue entries were consumed; first sight also
    // leaves one dirty(treasury) row for the worker's treasury drain.
    expect(await dirtyCount(world.pool)).toBe(1);
    const remainingDirty = await world.pool.query<{ lane: string }>('SELECT lane FROM dirty');
    expect(remainingDirty.rows.map((row) => row.lane)).toEqual(['treasury']);

    // The request path defers the combo-wide refresh: it must not write the
    // marker, or the timed lane would skip the batch.
    const marker = await world.pool.query<{ count: string }>(
      'SELECT count(*)::text AS count FROM threshold_state',
    );
    expect(marker.rows[0]?.count).toBe('0');
  });

  it('uses single-row dirty lookups and skips readWatermark when 500+ dirty rows exist', async () => {
    const world = await setupWorld([
      fakeVerse({ verseId: 7n, ts: 1_700_000_100n, normal: 10n * E18, leverage: 4n * E18 }),
    ]);
    await world.pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at, last_error)
       SELECT $1, g::numeric, l, 0, now() - interval '1 hour', 'seed error'
       FROM generate_series(1001, 1500) AS g
       CROSS JOIN (VALUES ('structure'), ('price')) AS lanes(l)`,
      [CHAIN_A],
    );
    await world.pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at, last_error)
       VALUES ($1, 7, 'structure', 2, now() - interval '1 second', 'old struct err')`,
      [CHAIN_A],
    );

    const dirtyRowCounts: number[] = [];
    const origQuery = world.pool.query.bind(world.pool);
    const querySpy = vi.spyOn(world.pool, 'query').mockImplementation((async (
      textOrConfig: string | { text: string },
      values?: unknown[],
    ) => {
      const res = await origQuery(textOrConfig as never, values as never);
      const sql = typeof textOrConfig === 'string' ? textOrConfig : textOrConfig.text;
      if (sql.includes('SELECT') && sql.includes('FROM dirty')) {
        dirtyRowCounts.push(res.rowCount ?? res.rows.length);
      }
      return res;
    }) as typeof world.pool.query);
    const readWatermarkSpy = vi.spyOn(world.deps.structure.watermark, 'readWatermark');

    const response = await world.post({ chainId: CHAIN_A, verseId: '7' });
    querySpy.mockRestore();
    expect(response.status).toBe(200);
    expect(await response.json()).toEqual({ ok: true });
    expect(dirtyRowCounts).toEqual([1, 1]);
    expect(readWatermarkSpy).not.toHaveBeenCalled();
    expect(await metricsRow(world.pool, 7n)).toMatchObject({
      size_uasset: (14n * E18).toString(),
      market_cap_uasset: 35_000_000_000_000_000_000n.toString(),
    });
  });

  it('recomputes a verse whose dirty rows are backed off or exhausted', async () => {
    const world = await setupWorld([
      fakeVerse({ verseId: 7n, ts: 1_700_000_100n, normal: 10n * E18 }),
      fakeVerse({ verseId: 8n, ts: 1_700_000_200n, normal: 3n * E18 }),
    ]);
    await world.pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at, last_error)
       VALUES ($1, 7, 'structure', 2, now() + interval '1 hour', 'backoff'),
              ($1, 7, 'price', 2, now() + interval '1 hour', 'backoff'),
              ($1, 8, 'structure', 5, now() - interval '1 second', 'exhausted'),
              ($1, 8, 'price', 5, now() - interval '1 second', 'exhausted')`,
      [CHAIN_A],
    );

    expect((await world.post({ chainId: CHAIN_A, verseId: '7' })).status).toBe(200);
    expect((await world.post({ chainId: CHAIN_A, verseId: '8' })).status).toBe(200);
    expect(await metricsRow(world.pool, 7n)).toMatchObject({ size_uasset: (10n * E18).toString() });
    expect(await metricsRow(world.pool, 8n)).toMatchObject({ size_uasset: (3n * E18).toString() });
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

  it('answers a non-POST method with 405 before the token check', async () => {
    const world = await setupWorld([fakeVerse({ verseId: 7n, ts: 1_700_000_100n })]);

    const get = await fetch(world.url);
    expect(get.status).toBe(405);
    expect(await get.json()).toEqual({ ok: false, error: 'method not allowed' });

    // Not a 401: the method is rejected even without a token.
    const put = await fetch(world.url, { method: 'PUT', body: '{}' });
    expect(put.status).toBe(405);
    expect(await rowCount(world.pool)).toBe(0);
    expect(world.graph.queries).toEqual([]);
  });

  it('answers an unknown path with 404', async () => {
    const world = await setupWorld([fakeVerse({ verseId: 7n, ts: 1_700_000_100n })]);

    const response = await fetch(`${world.url}/extra`, {
      method: 'POST',
      headers: { 'x-recompute-token': RECOMPUTE_TOKEN },
      body: JSON.stringify({ chainId: CHAIN_A, verseId: '7' }),
    });
    expect(response.status).toBe(404);
    expect(await response.json()).toEqual({ ok: false, error: 'not found' });
    expect(await rowCount(world.pool)).toBe(0);
    expect(world.graph.queries).toEqual([]);
  });

  it('is idempotent: a repeated call yields the same row values and no duplicate row', async () => {
    const world = await setupWorld([
      fakeVerse({
        verseId: 7n,
        ts: 1_700_000_100n,
        normal: 10n * E18,
        leverage: 4n * E18,
        holders: 3,
      }),
    ]);

    expect((await world.post({ chainId: CHAIN_A, verseId: '7' })).status).toBe(200);
    const first = await metricsRow(world.pool, 7n);
    const priceRowCounts: { metrics: number[]; totals: number[] } = { metrics: [], totals: [] };
    const originalQuery = world.pool.query.bind(world.pool);
    vi.spyOn(world.pool, 'query').mockImplementation((async (text: string, params?: unknown[]) => {
      const result = await originalQuery(text as never, params as never);
      const sql = String(text);
      if (sql.includes('UPDATE verse_metrics') && sql.includes('local_market_value_uasset')) {
        priceRowCounts.metrics.push(result.rowCount ?? 0);
      }
      if (sql.includes('INSERT INTO verse_totals') && sql.includes('market_cap_uasset')) {
        priceRowCounts.totals.push(result.rowCount ?? 0);
      }
      return result;
    }) as typeof world.pool.query);
    expect((await world.post({ chainId: CHAIN_A, verseId: '7' })).status).toBe(200);
    expect(priceRowCounts).toEqual({ metrics: [0], totals: [0] });
    const second = await metricsRow(world.pool, 7n);

    expect(second).toEqual(first);
    expect(await rowCount(world.pool)).toBe(1);
    // The idempotent replay re-enqueues the treasury request but never adds a
    // second row for the same (chain, verse, lane).
    expect(await dirtyCount(world.pool)).toBe(1);
    const marker = await world.pool.query<{ count: string }>(
      'SELECT count(*)::text AS count FROM threshold_state',
    );
    expect(marker.rows[0]?.count).toBe('0');
  });

  it('answers malformed JSON with 400', async () => {
    const world = await setupWorld([fakeVerse({ verseId: 7n, ts: 1_700_000_100n })]);

    const response = await world.post('{"chainId": 421614, "verseId": ');
    expect(response.status).toBe(400);
    expect(await response.json()).toEqual({ ok: false, error: 'invalid JSON body' });
    expect(await rowCount(world.pool)).toBe(0);
  });

  it('answers an oversized body with 413', async () => {
    const world = await setupWorld([fakeVerse({ verseId: 7n, ts: 1_700_000_100n })]);

    const oversized = JSON.stringify({
      chainId: CHAIN_A,
      verseId: '7',
      padding: 'x'.repeat(64 * 1024),
    });
    const response = await world.post(oversized);
    expect(response.status).toBe(413);
    expect(await response.json()).toEqual({ ok: false, error: 'request body too large' });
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

  it('rejects a verseId that does not fit in uint256 with 400 and names the limit', async () => {
    const world = await setupWorld([fakeVerse({ verseId: 7n, ts: 1_700_000_100n })]);

    // 2^256 is still a 78-digit decimal string, so only the range check can reject it.
    const response = await world.post({ chainId: CHAIN_A, verseId: (1n << 256n).toString() });
    expect(response.status).toBe(400);
    const body = (await response.json()) as { ok: boolean; error: string; issues: string[] };
    expect(body).toEqual({
      ok: false,
      error: 'invalid body',
      issues: ['verseId: exceeds uint256'],
    });
    expect(await rowCount(world.pool)).toBe(0);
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

  it('answers an unready indexer with 503 and the probe reason, not "verse not found"', async () => {
    const world = await setupWorld([fakeVerse({ verseId: 7n, ts: 1_700_000_100n })]);
    // A subgraph redeployed without the readiness field: the lane writes nothing.
    world.graph.probeError = true;

    const response = await world.post({ chainId: CHAIN_A, verseId: '7' });
    expect(response.status).toBe(503);
    expect(await response.json()).toEqual({
      ok: false,
      error:
        'indexer not ready on chain 421614: indexer lacks lastActivityAt/totalLeveragedDebt/totalCreditInterest: ' +
        'Cannot query field `lastActivityAt` on type `Verse`',
    });
    expect(await rowCount(world.pool)).toBe(0);
    // The request's own dirty row is left for the timed lane, untouched: a
    // skipped chain must not burn an attempt (five would retire the row).
    const { rows: dirty } = await world.pool.query<{ attempts: number }>(
      `SELECT attempts FROM dirty WHERE chain_id = $1 AND verse_id = '7' AND lane = 'structure'`,
      [CHAIN_A],
    );
    expect(dirty.map((row) => row.attempts)).toEqual([0]);
  });

  it('answers an unexpected failure with 500 and stays usable', async () => {
    const world = await setupWorld([
      fakeVerse({ verseId: 7n, ts: 1_700_000_100n }),
      fakeVerse({ verseId: 8n, ts: 1_700_000_200n }),
    ]);
    // A dependency failing with a plain error (not a RecomputeError) is a bug, not a
    // bad request or an upstream outage: the caller must not see it dressed up as one.
    const enqueueDirty = world.deps.structure.dirty.enqueueDirty;
    world.deps.structure.dirty.enqueueDirty = async () => {
      throw new TypeError('queue down');
    };

    const response = await world.post({ chainId: CHAIN_A, verseId: '7' });
    expect(response.status).toBe(500);
    expect(await response.json()).toEqual({ ok: false, error: 'recompute failed' });

    world.deps.structure.dirty.enqueueDirty = enqueueDirty;
    expect((await world.post({ chainId: CHAIN_A, verseId: '8' })).status).toBe(200);
  });

  it('names the expected verseId wire type in the 400 issues', async () => {
    const world = await setupWorld([fakeVerse({ verseId: 7n, ts: 1_700_000_100n })]);

    // A JSON number is rejected before it can be rounded.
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

    const timedOut = await world.post({ chainId: CHAIN_A, verseId: '7' });
    // The 504 deadline branch (not the slow 500 ms lane) proves the timeout won;
    // no wall-clock bound is asserted because scheduling jitter can delay the
    // response without changing which branch answered.
    expect(timedOut.status).toBe(504);
    expect(await timedOut.json()).toEqual({ ok: false, error: 'timeout' });

    // Same server, same pool: the deadline must not wedge either.
    world.deps.config.recomputeTimeoutMs = 5_000;
    const next = await world.post({ chainId: CHAIN_A, verseId: '8' });
    expect(next.status).toBe(200);
    expect(await next.json()).toEqual({ ok: true });
    expect(await metricsRow(world.pool, 8n)).toMatchObject({
      size_uasset: (3n * E18).toString(),
      market_cap_uasset: 2_100_000_000_000_000_000n.toString(), // 3e18 × 7/10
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

  it('binds to an explicit host', async () => {
    const world = await setupWorld();
    const other = createRecomputeServer(world.deps);
    try {
      const port = await other.start(0, '127.0.0.2');
      expect(other.address()).toEqual({ address: '127.0.0.2', port });
    } finally {
      await other.close();
    }
  });
});

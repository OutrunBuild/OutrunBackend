// Ingest layer contract: keyset paging against a fake Graph HTTP port
// (node:http on 127.0.0.1, no outbound network) plus the Postgres-backed
// watermark / dirty / heartbeat stores. Numeric columns (verse_id, legs,
// timestamps) round-trip as strings -> BigInt and never through Number.
import { createServer, type Server } from 'node:http';
import { fileURLToPath } from 'node:url';

import { Pool } from 'pg';
import { runner } from 'node-pg-migrate';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import { loadConfig } from '../src/config.ts';
import { createGraphReader, GraphError } from '../src/ingest/graph.ts';
import { createDirtyStore } from '../src/ingest/dirty.ts';
import { beatHeartbeat, createWatermarkStore } from '../src/ingest/watermark.ts';

// ---------------------------------------------------------------------------
// Fake Graph port
// ---------------------------------------------------------------------------

/** One Verse entity exactly as graph-node serializes it (BigInt -> string). */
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

type RecordedRequest = { query: string; variables: Record<string, unknown> };

type GraphResponse = { status?: number; body: unknown };
type GraphHandler = (variables: Record<string, unknown>, query: string) => GraphResponse;

type FakeGraph = {
  url: string;
  requests: RecordedRequest[];
  setHandler: (handler: GraphHandler) => void;
  close: () => Promise<void>;
};

async function startFakeGraph(initial: GraphHandler): Promise<FakeGraph> {
  const requests: RecordedRequest[] = [];
  let handler = initial;
  const server: Server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', (chunk: Buffer) => chunks.push(chunk));
    req.on('end', () => {
      const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as {
        query: string;
        variables?: Record<string, unknown>;
      };
      requests.push({ query: body.query, variables: body.variables ?? {} });
      const out = handler(body.variables ?? {}, body.query);
      res.statusCode = out.status ?? 200;
      res.setHeader('content-type', 'application/json');
      res.end(JSON.stringify(out.body));
    });
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  if (address === null || typeof address === 'string') {
    throw new Error('fake graph port did not return an ephemeral port');
  }
  return {
    url: `http://127.0.0.1:${address.port}/graphql`,
    requests,
    setHandler: (next: GraphHandler) => {
      handler = next;
    },
    close: () =>
      new Promise<void>((resolve, reject) =>
        server.close((error) => (error === undefined ? resolve() : reject(error))),
      ),
  };
}

const STAGES = ['genesis', 'locked', 'unlocked', 'refund'] as const;
const U_ASSETS = [
  '0x111644088892a3475920f34197413df4e5330571',
  '0x2f5aeebad7a7273d48fc1418bfdf61a3b0966d44',
  '0xb8dd7f57bfbd59baba3786b0cba2344cc832347c',
] as const;

/**
 * 1500 rows with lastActivityAt ties of 3 — the page boundary (row 1000) lands
 * inside a tie group, so a cursor that only advanced the timestamp would either
 * duplicate or drop rows. Row 1500 carries a >2^200 verseId to prove the whole
 * path stays out of Number.
 */
function buildDataset(): FakeVerse[] {
  const rows: FakeVerse[] = [];
  for (let i = 0; i < 1500; i++) {
    const verseId = i === 1499 ? (1n << 200n) + 7n : BigInt(i + 1);
    const lastActivityAt = 1_700_000_000n + BigInt(Math.floor(i / 3));
    rows.push({
      id: `421614-${verseId.toString()}`,
      chainId: 421614,
      verseId: verseId.toString(),
      uAsset: U_ASSETS[i % 3]!,
      stage: STAGES[i % 4]!,
      flashGenesis: i % 2 === 0,
      totalGenesisFunds: (BigInt(i + 1) * 10n ** 18n).toString(),
      totalLeveragedInterest: (BigInt(i) * 5n * 10n ** 17n).toString(),
      totalPreorderFunds: (BigInt(i) * 10n ** 17n).toString(),
      participantCount: i,
      endTime: (1_700_100_000n + BigInt(i)).toString(),
      unlockTime: (1_700_200_000n + BigInt(i)).toString(),
      registeredAtTimestamp: (1_699_000_000n + BigInt(i)).toString(),
      omnichainIds: ['421614', '84532'],
      lastActivityAt: lastActivityAt.toString(),
    });
  }
  return rows;
}

/** The total order the endpoint promises: (lastActivityAt asc, id asc). */
function byKeyset(a: FakeVerse, b: FakeVerse): number {
  const tsA = BigInt(a.lastActivityAt);
  const tsB = BigInt(b.lastActivityAt);
  if (tsA !== tsB) return tsA < tsB ? -1 : 1;
  return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
}

/** Faithful graph-node semantics for the three reader documents. */
function keysetPage(dataset: FakeVerse[], variables: Record<string, unknown>): FakeVerse[] {
  const first = Number(variables.first);
  if (variables.afterTs !== undefined) {
    const afterTs = BigInt(String(variables.afterTs));
    return dataset
      .filter((row) => BigInt(row.lastActivityAt) > afterTs)
      .sort(byKeyset)
      .slice(0, first);
  }
  if (variables.ts !== undefined) {
    const ts = BigInt(String(variables.ts));
    const afterId = String(variables.afterId ?? '');
    return dataset
      .filter((row) => BigInt(row.lastActivityAt) === ts && row.id > afterId)
      .sort(byKeyset)
      .slice(0, first);
  }
  const since = BigInt(String(variables.since));
  const afterId = String(variables.afterId ?? '');
  return dataset
    .filter((row) => BigInt(row.lastActivityAt) >= since && row.id > afterId)
    .sort(byKeyset)
    .slice(0, first);
}

function keysetHandler(dataset: FakeVerse[]): GraphHandler {
  return (variables) => ({
    body: {
      data: {
        verses: keysetPage(dataset, variables),
        _meta: { block: { number: '424242' } },
      },
    },
  });
}

function envPointingAt(url: string): Record<string, string> {
  return {
    DATABASE_URL: 'postgres:///outrun_test?host=/var/run/postgresql',
    RECOMPUTE_TOKEN: 'test-token',
    SUBGRAPH_URL_421614: url,
    SUBGRAPH_URL_84532: url,
    SUBGRAPH_URL_11155111: url,
  };
}

// ---------------------------------------------------------------------------
// Graph reader (fake HTTP port)
// ---------------------------------------------------------------------------

describe('createGraphReader / fetchChangedVerses', () => {
  const dataset = buildDataset();
  const sortedIds = [...dataset].sort(byKeyset).map((row) => row.id);
  let graph: FakeGraph;

  beforeAll(async () => {
    graph = await startFakeGraph(keysetHandler(dataset));
  });

  afterAll(async () => {
    await graph.close();
  });

  it('walks a 1500-row page set without duplicates or gaps', async () => {
    const reader = createGraphReader(loadConfig(envPointingAt(graph.url)));

    const collected: string[] = [];
    const pageLengths: number[] = [];
    for await (const page of reader.fetchChangedVerses(421614, 0n, '')) {
      pageLengths.push(page.verses.length);
      collected.push(...page.verses.map((row) => row.id));
      expect(page.headBlock).toBe(424242n);
    }

    // The page boundary lands inside the ts=333 tie group, so the tie drain
    // finishes that group (2 rows) before the strict-activity page follows.
    expect(pageLengths).toEqual([1000, 2, 498]);
    // start page, one empty tie-group probe, then the strict-activity page
    expect(graph.requests).toHaveLength(3);
    // exactly the dataset, in the endpoint's (lastActivityAt, id) order
    expect(collected).toEqual(sortedIds);
  });

  it('sends the start/tie/after filter shapes and advances both cursor components', async () => {
    graph.requests.length = 0;
    const reader = createGraphReader(loadConfig(envPointingAt(graph.url)));

    const pages = [];
    for await (const page of reader.fetchChangedVerses(421614, 0n, '')) {
      pages.push(page);
    }

    const [first, tie, after] = graph.requests;
    expect(first?.variables).toEqual({ since: '0', first: 1000 });
    for (const request of graph.requests) {
      expect(request.query).toContain('first: $first');
      expect(request.query).toContain('orderBy: lastActivityAt');
      expect(request.query).toContain('orderDirection: asc');
      expect(request.query).toContain('_meta');
      expect(request.query).toContain('block');
      expect(request.query).toContain('number');
    }
    // The first page drains its last timestamp group by id, then the walk
    // advances with lastActivityAt_gt (no id filter).
    const pageOneLast = pages[0]!.verses[pages[0]!.verses.length - 1]!;
    expect(tie?.query).toContain('lastActivityAt_gte: $ts');
    expect(tie?.query).toContain('lastActivityAt_lte: $ts');
    expect(tie?.query).toContain('id_gt: $afterId');
    expect(tie?.variables).toEqual({
      ts: pageOneLast.lastActivityAt.toString(),
      afterId: pageOneLast.id,
      first: 1000,
    });
    expect(after?.query).toContain('lastActivityAt_gt: $afterTs');
    expect(after?.query).not.toContain('id_gt');
    expect(after?.variables).toEqual({
      afterTs: pageOneLast.lastActivityAt.toString(),
      first: 1000,
    });
  });

  it('never drops a low-id row with later activity across a page boundary', async () => {
    // Ids are lexicographic strings: `421614-1` sorts before `421614-10`. A
    // global `id_gt` cursor would exclude the later-activity row forever.
    const rows: FakeVerse[] = [
      { ...buildDataset()[0]!, id: '421614-9', verseId: '9', lastActivityAt: '100' },
      { ...buildDataset()[0]!, id: '421614-10', verseId: '10', lastActivityAt: '100' },
      { ...buildDataset()[0]!, id: '421614-1', verseId: '1', lastActivityAt: '200' },
      { ...buildDataset()[0]!, id: '421614-2', verseId: '2', lastActivityAt: '200' },
    ];
    const straddle = await startFakeGraph(keysetHandler(rows));
    try {
      const reader = createGraphReader(loadConfig(envPointingAt(straddle.url)));
      const collected: string[] = [];
      for await (const page of reader.fetchChangedVerses(421614, 0n, '', 2)) {
        collected.push(...page.verses.map((row) => row.id));
      }
      expect(collected).toEqual(['421614-10', '421614-9', '421614-1', '421614-2']);
      // The tie cursor never advances past an id the walk has not visited.
      const tieRequests = straddle.requests.filter((request) => request.variables.ts !== undefined);
      expect(tieRequests.map((request) => request.variables.afterId)).toEqual([
        '421614-9',
        '421614-2',
      ]);
    } finally {
      await straddle.close();
    }
  });

  it('decodes numeric fields as BigInt and keeps 2^200-scale verse ids exact', async () => {
    const reader = createGraphReader(loadConfig(envPointingAt(graph.url)));

    let huge = null;
    for await (const page of reader.fetchChangedVerses(421614, 0n, '')) {
      for (const verse of page.verses) {
        expect(typeof verse.verseId).toBe('bigint');
        expect(typeof verse.genesisRaised).toBe('bigint');
        expect(typeof verse.lastActivityAt).toBe('bigint');
        if (verse.verseId > (1n << 199n)) huge = verse;
      }
    }

    expect(huge?.verseId).toBe((1n << 200n) + 7n);
    expect(huge?.stage).toBe(STAGES[1499 % 4]);
    expect(huge?.omnichainIds).toEqual([421614n, 84532n]);
    expect(huge?.participantCount).toBe(1499);
  });

  it('rejects unknown chains with a GraphError', async () => {
    const reader = createGraphReader(loadConfig(envPointingAt(graph.url)));
    await expect(() => reader.fetchChangedVerses(31337, 0n, '').next()).rejects.toThrow(GraphError);
  });

  it('surfaces GraphQL error payloads as GraphError', async () => {
    graph.setHandler(() => ({ body: { errors: [{ message: 'indexer not ready' }] } }));
    try {
      const reader = createGraphReader(loadConfig(envPointingAt(graph.url)));
      await expect(() => reader.fetchChangedVerses(421614, 0n, '').next()).rejects.toThrow(
        /indexer not ready/,
      );
    } finally {
      graph.setHandler(keysetHandler(dataset));
    }
  });

  it('surfaces non-200 responses as GraphError', async () => {
    graph.setHandler(() => ({ status: 503, body: { data: null } }));
    try {
      const reader = createGraphReader(loadConfig(envPointingAt(graph.url)));
      await expect(() => reader.fetchChangedVerses(421614, 0n, '').next()).rejects.toThrow(
        GraphError,
      );
    } finally {
      graph.setHandler(keysetHandler(dataset));
    }
  });

  it('stops instead of looping when the endpoint repeats a full page', async () => {
    // A hostile port that ignores the cursor would loop forever; the reader
    // must detect a non-advancing keyset and throw.
    const frozen = keysetPage(dataset, { since: '0', afterId: '', first: 1000 });
    graph.setHandler(() => ({ body: { data: { verses: frozen, _meta: { block: { number: '1' } } } } }));
    try {
      const reader = createGraphReader(loadConfig(envPointingAt(graph.url)));
      const pages: number[] = [];
      await expect(
        (async () => {
          for await (const page of reader.fetchChangedVerses(421614, 0n, '')) {
            pages.push(page.verses.length);
          }
        })(),
      ).rejects.toThrow(GraphError);
      expect(pages).toEqual([1000]); // exactly one bogus page yielded, then the guard fired
    } finally {
      graph.setHandler(keysetHandler(dataset));
    }
  });
});

describe('createGraphReader / fetchVersesByIds', () => {
  const dataset = buildDataset();
  let graph: FakeGraph;

  beforeAll(async () => {
    graph = await startFakeGraph((variables) => ({
      body: {
        data: {
          verses: dataset
            .filter((row) =>
              (variables.ids as string[]).some((id) => BigInt(id) === BigInt(row.verseId)),
            )
            .slice(0, Number(variables.first)),
          _meta: { block: { number: '999' } },
        },
      },
    }));
  });

  afterAll(async () => {
    await graph.close();
  });

  it('batches reads through verseId_in and returns only matched rows', async () => {
    const reader = createGraphReader(loadConfig(envPointingAt(graph.url)));

    // dataset verse ids are 1..1499 plus (1n << 200n) + 7n as row 1500 — so
    // 1500n itself matches nothing and must not be fabricated
    const wanted = [1n, 2n, 3n, 1500n, (1n << 200n) + 7n];
    const matched = [1n, 2n, 3n, (1n << 200n) + 7n];
    const page = await reader.fetchVersesByIds(421614, wanted);

    expect(graph.requests).toHaveLength(1);
    expect(graph.requests[0]?.query).toContain('verseId_in: $ids');
    expect(graph.requests[0]?.variables.ids).toEqual(wanted.map((id) => id.toString()));
    expect(page.verses.map((row) => row.verseId).sort((a, b) => (a < b ? -1 : 1))).toEqual(
      [...matched].sort((a, b) => (a < b ? -1 : 1)),
    );
    expect(page.headBlock).toBe(999n);
  });

  it('chunks id batches at the 1000-row Graph cap', async () => {
    graph.requests.length = 0;
    const reader = createGraphReader(loadConfig(envPointingAt(graph.url)));

    const allIds = dataset.map((row) => BigInt(row.verseId));
    const page = await reader.fetchVersesByIds(421614, allIds);

    expect(graph.requests).toHaveLength(2);
    expect((graph.requests[0]?.variables.ids as string[]).length).toBe(1000);
    expect((graph.requests[1]?.variables.ids as string[]).length).toBe(500);
    expect(page.verses).toHaveLength(1500);
  });

  it('skips the network entirely for an empty id list', async () => {
    const reader = createGraphReader(loadConfig(envPointingAt(graph.url)));
    graph.requests.length = 0;

    const page = await reader.fetchVersesByIds(421614, []);

    expect(graph.requests).toHaveLength(0);
    expect(page.verses).toEqual([]);
    expect(page.headBlock).toBe(0n);
  });
});

// ---------------------------------------------------------------------------
// Postgres-backed stores (watermark / dirty / heartbeat)
// ---------------------------------------------------------------------------

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';
const itDb = it.skipIf(!databaseUrl);

describe('watermark store (sync_state)', () => {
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
    await pool.query('TRUNCATE sync_state, dirty, service_heartbeat');
  });

  afterAll(async () => {
    if (!databaseUrl) return;
    await pool.end();
  });

  itDb('reads null before any advance', async () => {
    const store = createWatermarkStore(pool);
    expect(await store.readWatermark(421614)).toBeNull();
  });

  itDb('advances only through advanceWatermark and keeps ids out of Number', async () => {
    const store = createWatermarkStore(pool);
    const hugeVerseId = (1n << 200n) + 42n;

    // reading must not create or move anything
    expect(await store.readWatermark(421614)).toBeNull();

    await store.advanceWatermark(421614, 1_700_000_100n, hugeVerseId);
    let watermark = await store.readWatermark(421614);
    expect(watermark?.lastActivityTs).toBe(1_700_000_100n);
    expect(watermark?.lastActivityVerse).toBe(hugeVerseId);

    // forward move
    await store.advanceWatermark(421614, 1_700_000_200n, 1n);
    watermark = await store.readWatermark(421614);
    expect(watermark?.lastActivityTs).toBe(1_700_000_200n);
    expect(watermark?.lastActivityVerse).toBe(1n);
  });

  itDb('never regresses the watermark (older ts, smaller id, or equal tuple)', async () => {
    const store = createWatermarkStore(pool);
    await store.advanceWatermark(421614, 100n, 5n);

    await store.advanceWatermark(421614, 50n, 999n); // older ts loses
    await store.advanceWatermark(421614, 100n, 3n); // equal ts, smaller id loses
    await store.advanceWatermark(421614, 100n, 5n); // exact same tuple: no-op
    let watermark = await store.readWatermark(421614);
    expect(watermark?.lastActivityTs).toBe(100n);
    expect(watermark?.lastActivityVerse).toBe(5n);

    await store.advanceWatermark(421614, 100n, 7n); // equal ts, larger id wins
    watermark = await store.readWatermark(421614);
    expect(watermark?.lastActivityVerse).toBe(7n);
  });

  itDb('keeps chains isolated and advances scanned monotonically', async () => {
    const store = createWatermarkStore(pool);
    await store.advanceWatermark(421614, 10n, 1n);
    await store.advanceWatermark(84532, 20n, 2n);

    expect((await store.readWatermark(421614))?.lastActivityTs).toBe(10n);
    expect((await store.readWatermark(84532))?.lastActivityTs).toBe(20n);

    await store.advanceScanned(421614, 1_000n, 55_000n);
    await store.advanceScanned(421614, 900n, 99_999n); // older ts loses
    await store.advanceScanned(421614, 1_000n, 54_999n); // equal ts, lower block loses
    await store.advanceScanned(421614, 1_000n, 55_001n); // equal ts, higher block wins

    const { rows } = await pool.query<{
      scanned_through_ts: string;
      scanned_through_block: string;
    }>('SELECT scanned_through_ts, scanned_through_block FROM sync_state WHERE chain_id = $1', [
      421614,
    ]);
    expect(rows[0]?.scanned_through_ts).toBe('1000');
    expect(rows[0]?.scanned_through_block).toBe('55001');
    // scanned advances must not touch the watermark
    expect((await store.readWatermark(421614))?.lastActivityTs).toBe(10n);
  });
});

describe('dirty store', () => {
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
    await pool.query('TRUNCATE sync_state, dirty, service_heartbeat');
  });

  afterAll(async () => {
    if (!databaseUrl) return;
    await pool.end();
  });

  itDb('enqueues idempotently and takes due rows without bumping attempts', async () => {
    const store = createDirtyStore(pool);

    await store.enqueueDirty(421614, 7n, 'price');
    await store.enqueueDirty(421614, 7n, 'price'); // second enqueue: no reset, no error

    const taken = await store.takeDirty('price', 10);
    expect(taken.map((row) => row.verseId)).toEqual([7n]);
    expect(taken[0]?.attempts).toBe(0);
    // structure lane is a different queue
    expect(await store.takeDirty('structure', 10)).toEqual([]);
  });

  itDb('increments attempts on failure and backs off before the next take', async () => {
    const store = createDirtyStore(pool);
    await store.enqueueDirty(421614, 9n, 'price');

    const [row] = await store.takeDirty('price', 10);
    await store.markDirtyFailed([row!], 'rpc timeout');

    // backoff pushes next_attempt_at into the future: nothing is due right now
    expect(await store.takeDirty('price', 10)).toEqual([]);
    const { rows } = await pool.query<{ attempts: number; last_error: string | null }>(
      'SELECT attempts, last_error FROM dirty WHERE chain_id = $1 AND verse_id = $2',
      [421614, '9'],
    );
    expect(rows[0]?.attempts).toBe(1);
    expect(rows[0]?.last_error).toBe('rpc timeout');

    // once the backoff elapses the row becomes due again, with its counter kept
    await pool.query("UPDATE dirty SET next_attempt_at = now() - interval '1 second'");
    const retry = await store.takeDirty('price', 10);
    expect(retry[0]?.attempts).toBe(1);
  });

  itDb('stops re-taking a row after 5 failed attempts', async () => {
    const store = createDirtyStore(pool, { backoffMsAt: () => 0 });
    await store.enqueueDirty(421614, 11n, 'structure');

    for (let attempt = 1; attempt <= 5; attempt++) {
      const rows = await store.takeDirty('structure', 10);
      expect(rows).toHaveLength(1);
      await store.markDirtyFailed(rows, `failure ${attempt}`);
    }

    expect(await store.takeDirty('structure', 10)).toEqual([]); // capped: poison row stays
    const { rows } = await pool.query<{ attempts: number }>(
      'SELECT attempts FROM dirty WHERE chain_id = $1 AND verse_id = $2',
      [421614, '11'],
    );
    expect(rows[0]?.attempts).toBe(5);
  });

  itDb('re-enqueue after failures preserves the attempt counter', async () => {
    const store = createDirtyStore(pool, { backoffMsAt: () => 0 });
    await store.enqueueDirty(84532, 3n, 'price');

    const [row] = await store.takeDirty('price', 10);
    await store.markDirtyFailed([row!], 'boom');

    await store.enqueueDirty(84532, 3n, 'price'); // must NOT reset attempts to 0
    const { rows } = await pool.query<{ attempts: number }>(
      'SELECT attempts FROM dirty WHERE chain_id = $1 AND verse_id = $2',
      [84532, '3'],
    );
    expect(rows[0]?.attempts).toBe(1);
  });

  itDb('clears exactly the taken rows and keeps other lanes/verses intact', async () => {
    const store = createDirtyStore(pool, { backoffMsAt: () => 0 });
    await store.enqueueDirty(421614, 1n, 'price');
    await store.enqueueDirty(421614, 2n, 'price');
    await store.enqueueDirty(421614, 1n, 'treasury');

    const taken = await store.takeDirty('price', 10);
    expect(taken.map((row) => row.verseId).sort((a, b) => (a < b ? -1 : 1))).toEqual([1n, 2n]);

    await store.clearDirty([taken[0]!]); // clear only verse 1 on the price lane

    const remaining = await store.takeDirty('price', 10);
    expect(remaining.map((row) => row.verseId)).toEqual([2n]);
    const treasury = await store.takeDirty('treasury', 10);
    expect(treasury.map((row) => row.verseId)).toEqual([1n]); // untouched lane+verse survives
  });

  itDb('keeps 2^200-scale verse ids exact end to end', async () => {
    const store = createDirtyStore(pool);
    const huge = (1n << 200n) + 5n;
    await store.enqueueDirty(11155111, huge, 'price');

    const [row] = await store.takeDirty('price', 10);
    expect(row?.verseId).toBe(huge);
    await store.clearDirty([row!]);
    expect(await store.takeDirty('price', 10)).toEqual([]);
  });
});

describe('beatHeartbeat (service_heartbeat)', () => {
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
    await pool.query('TRUNCATE sync_state, dirty, service_heartbeat');
  });

  afterAll(async () => {
    if (!databaseUrl) return;
    await pool.end();
  });

  itDb('upserts a single row per service id and refreshes beat_at', async () => {
    await beatHeartbeat(pool);
    await new Promise((resolve) => setTimeout(resolve, 25));
    await beatHeartbeat(pool, { note: 'structure round done' });

    const { rows } = await pool.query<{ id: string; beat_at: Date; note: string | null }>(
      'SELECT id, beat_at, note FROM service_heartbeat',
    );
    expect(rows).toHaveLength(1);
    expect(rows[0]?.id).toBe('worker');
    expect(rows[0]?.note).toBe('structure round done');
    expect(rows[0]?.beat_at.valueOf()).toBeGreaterThan(0);
  });

  itDb('keeps distinct ids on separate rows', async () => {
    await beatHeartbeat(pool, { id: 'worker', note: 'a' });
    await beatHeartbeat(pool, { id: 'backfill', note: 'b' });

    const { rows } = await pool.query<{ id: string }>('SELECT id FROM service_heartbeat');
    expect(rows.map((row) => row.id).sort()).toEqual(['backfill', 'worker']);
  });
});

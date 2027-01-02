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
import { createDirtyStore, requeueDirty } from '../src/ingest/dirty.ts';
import { advanceHourBucketThrough } from '../src/ingest/hour-buckets.ts';
import { beatHeartbeat, createWatermarkStore } from '../src/ingest/watermark.ts';
import { byKeyset, keysetPage, pickRequested } from './helpers/graph.ts';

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
      totalCreditInterest: (BigInt(i) * 3n * 10n ** 17n).toString(),
      totalLeveragedDebt: (BigInt(i) * 5n * 10n ** 18n).toString(),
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

function keysetHandler(dataset: FakeVerse[]): GraphHandler {
  return (variables, query) => ({
    body: {
      data: {
        verses: keysetPage(dataset, variables).map((row) => pickRequested(query, row)),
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

    // The activity page ends inside the ts=333 tie group, so its trailing
    // group is held back and drained in id order before the strict-activity
    // page follows.
    expect(pageLengths).toEqual([999, 3, 498]);
    // start page, one id-ordered tie page, then the strict-activity page
    expect(graph.requests).toHaveLength(3);
    // exactly the dataset, in the endpoint's (lastActivityAt, id) order
    expect(collected).toEqual(sortedIds);
  });

  it('decodes a numeric _meta.block.number (GraphQL Int) into headBlock', async () => {
    const one = dataset[0]!;
    const numericMeta = await startFakeGraph((_variables, query) => ({
      body: {
        data: {
          verses: [pickRequested(query, one)],
          _meta: { block: { number: 4242 } },
        },
      },
    }));
    try {
      const reader = createGraphReader(loadConfig(envPointingAt(numericMeta.url)));
      const page = await reader.fetchVersesByIds(421614, [BigInt(one.verseId)]);
      expect(page.headBlock).toBe(4242n);
    } finally {
      await numericMeta.close();
    }
  });

  it('sends the start/tie/after filter shapes and advances both cursor components', async () => {
    graph.requests.length = 0;
    const reader = createGraphReader(loadConfig(envPointingAt(graph.url)));

    for await (const _page of reader.fetchChangedVerses(421614, 0n, '')) {
      // drain
    }

    const [first, tie, after] = graph.requests;
    expect(first?.variables).toEqual({ since: '0', first: 1000 });
    for (const request of graph.requests) {
      expect(request.query).toContain('first: $first');
      expect(request.query).toContain('orderDirection: asc');
      expect(request.query).toContain('_meta');
      expect(request.query).toContain('block');
      expect(request.query).toContain('number');
    }
    expect(first?.query).toContain('orderBy: lastActivityAt');
    expect(after?.query).toContain('orderBy: lastActivityAt');
    // The held-back timestamp group is drained in id order from its beginning;
    // only that order makes the id cursor safe under arbitrary tie ordering.
    const lastGroupTs = dataset[999]!.lastActivityAt; // the page's trailing group
    expect(tie?.query).toContain('lastActivityAt_gte: $ts');
    expect(tie?.query).toContain('lastActivityAt_lte: $ts');
    expect(tie?.query).not.toContain('id_gt');
    expect(tie?.query).toContain('orderBy: id');
    expect(tie?.variables).toEqual({
      ts: lastGroupTs,
      first: 1000,
    });
    expect(after?.query).toContain('lastActivityAt_gt: $afterTs');
    expect(after?.query).not.toContain('id_gt');
    expect(after?.variables).toEqual({
      afterTs: lastGroupTs,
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
      // Every tie group starts from an empty id cursor (safe: it re-reads the
      // group from the beginning), then advances by the last visited id.
      const tieRequests = straddle.requests.filter((request) => request.variables.ts !== undefined);
      expect(tieRequests.map((request) => request.variables.afterId)).toEqual([
        undefined,
        '421614-9',
        undefined,
        '421614-2',
      ]);
    } finally {
      await straddle.close();
    }
  });

  it('rejects a tie page that is not id-ordered instead of skipping a smaller id', async () => {
    const rows: FakeVerse[] = [
      { ...buildDataset()[0]!, id: '421614-10', verseId: '10', lastActivityAt: '100' },
      { ...buildDataset()[0]!, id: '421614-9', verseId: '9', lastActivityAt: '100' },
    ];
    const unordered = await startFakeGraph((variables, query) => ({
      body: {
        data: {
          verses: (variables.ts === undefined ? rows : [...rows].reverse()).map((row) =>
            pickRequested(query, row),
          ),
          _meta: { block: { number: '1' } },
        },
      },
    }));
    try {
      const reader = createGraphReader(loadConfig(envPointingAt(unordered.url)));
      await expect(
        (async () => {
          for await (const _page of reader.fetchChangedVerses(421614, 0n, '', 2)) {
            // drain
          }
        })(),
      ).rejects.toThrow(/not id-ordered/);
    } finally {
      await unordered.close();
    }
  });

  it('rejects a tie page that mixes timestamp groups', async () => {
    const base = buildDataset()[0]!;
    const start = [
      { ...base, id: '421614-1', verseId: '1', lastActivityAt: '100' },
      { ...base, id: '421614-2', verseId: '2', lastActivityAt: '100' },
    ];
    const mixed = [
      // A later group leaked into the head of the tie page; the last row still
      // matches the cursor group, so only a per-row check catches it. Yielding
      // it here and again from the after-walk would duplicate rows.
      { ...base, id: '421614-3', verseId: '3', lastActivityAt: '101' },
      { ...base, id: '421614-4', verseId: '4', lastActivityAt: '100' },
    ];
    const graph = await startFakeGraph((variables, query) => ({
      body: {
        data: {
          verses: (variables.ts === undefined ? start : mixed).map((row) =>
            pickRequested(query, row),
          ),
          _meta: { block: { number: '1' } },
        },
      },
    }));
    try {
      const reader = createGraphReader(loadConfig(envPointingAt(graph.url)));
      await expect(
        (async () => {
          for await (const _page of reader.fetchChangedVerses(421614, 0n, '', 2)) {
            // drain
          }
        })(),
      ).rejects.toThrow(/timestamp group/);
    } finally {
      await graph.close();
    }
  });

  it('decodes every requested field and keeps 2^200-scale verse ids exact', async () => {
    const reader = createGraphReader(loadConfig(envPointingAt(graph.url)));

    let huge = null;
    for await (const page of reader.fetchChangedVerses(421614, 0n, '')) {
      for (const verse of page.verses) {
        expect(typeof verse.verseId).toBe('bigint');
        expect(typeof verse.genesisRaised).toBe('bigint');
        expect(typeof verse.lastActivityAt).toBe('bigint');
        if (verse.verseId > 1n << 199n) huge = verse;
      }
    }

    // Hand-derived from buildDataset() for row 1499 — the whole wire shape, so a field
    // dropped from the reader's selection set fails here and not only further downstream.
    // chainId is the requested chain, not a wire field: the reader stamps it from its
    // own argument (the subgraph drops it from the response otherwise).
    expect(huge).toEqual({
      id: `421614-${((1n << 200n) + 7n).toString()}`,
      chainId: 421614,
      verseId: (1n << 200n) + 7n,
      uAsset: U_ASSETS[2],
      stage: 'refund',
      flashGenesis: false,
      genesisRaised: 1_500n * 10n ** 18n,
      leverageInterest: 1_499n * 5n * 10n ** 17n,
      creditInterest: 1_499n * 3n * 10n ** 17n,
      leveragedDebt: 1_499n * 5n * 10n ** 18n,
      preorderRaised: 1_499n * 10n ** 17n,
      participantCount: 1499,
      endTime: 1_700_101_499n,
      unlockTime: 1_700_201_499n,
      registeredAtTimestamp: 1_699_001_499n,
      omnichainIds: [421614n, 84532n],
      lastActivityAt: 1_700_000_499n,
    });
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
    const tieTs = dataset[999]!.lastActivityAt;
    // The held-back group re-read in id order: a full, id-ordered page the
    // hostile port returns unchanged for every tie request. The start page
    // above is activity-ordered and would fail the id-order guard instead,
    // so this fixture is what actually exercises the non-advancing cursor.
    // `orderBy: id` is lexicographic on the "{chainId}-{verseId}" string.
    const repeated = Array.from({ length: 1000 }, (_, index) => String(index + 1))
      .sort()
      .map((verseId) => ({
        ...dataset[0]!,
        id: `421614-${verseId}`,
        verseId,
        lastActivityAt: tieTs,
      }));
    graph.setHandler((variables, query) => ({
      body: {
        data: {
          verses: (variables.ts === undefined ? frozen : repeated).map((row) =>
            pickRequested(query, row),
          ),
          _meta: { block: { number: '1' } },
        },
      },
    }));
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
      // The legitimate prefix before the held-back group is yielded first,
      // then the id-ordered tie page; the repeated page cannot advance the
      // cursor and the guard fires before it is yielded again.
      expect(pages).toEqual([999, 1000]);
    } finally {
      graph.setHandler(keysetHandler(dataset));
    }
  });

  it('fails instead of dropping a held timestamp group when the tie-open page is empty', async () => {
    const startPage = keysetPage(dataset, { since: '0', afterId: '', first: 1000 });
    graph.setHandler((variables, query) => {
      if (variables.ts !== undefined) {
        return { body: { data: { verses: [], _meta: { block: { number: '1' } } } } };
      }
      return {
        body: {
          data: {
            verses: startPage.map((row) => pickRequested(query, row)),
            _meta: { block: { number: '1' } },
          },
        },
      };
    });
    try {
      const reader = createGraphReader(loadConfig(envPointingAt(graph.url)));
      await expect(
        (async () => {
          for await (const _page of reader.fetchChangedVerses(421614, 0n, '')) {
            // drain
          }
        })(),
      ).rejects.toThrow(/empty tie-open page/);
    } finally {
      graph.setHandler(keysetHandler(dataset));
    }
  });
});

describe('createGraphReader / fetchVerseIds', () => {
  const dataset = buildDataset();
  const sortedIds = [...dataset].sort(byKeyset).map((row) => row.id);
  let graph: FakeGraph;

  beforeAll(async () => {
    graph = await startFakeGraph(keysetHandler(dataset));
  });

  afterAll(async () => {
    await graph.close();
  });

  it('walks 1500 rows with tie groups selecting only id, verseId, and lastActivityAt', async () => {
    const reader = createGraphReader(loadConfig(envPointingAt(graph.url)));
    const collected: string[] = [];
    const pageLengths: number[] = [];
    let huge: unknown = null;

    for await (const page of reader.fetchVerseIds!(421614, 0n, '')) {
      pageLengths.push(page.verses.length);
      expect(page.headBlock).toBe(424242n);
      for (const row of page.verses) {
        expect(Object.keys(row).sort()).toEqual(['chainId', 'id', 'lastActivityAt', 'verseId']);
        collected.push(row.id);
        if (row.verseId > 1n << 199n) huge = row;
      }
    }

    expect(pageLengths).toEqual([999, 3, 498]);
    expect(graph.requests).toHaveLength(3);
    expect(collected).toEqual(sortedIds);
    expect(huge).toEqual({
      id: `421614-${((1n << 200n) + 7n).toString()}`,
      chainId: 421614,
      verseId: (1n << 200n) + 7n,
      lastActivityAt: BigInt(dataset[1499]!.lastActivityAt),
    });
    for (const request of graph.requests) {
      expect(request.query).toContain('ChangedVerseIds');
      const block = /verses\([^)]*\)\s*\{([^}]*)\}/.exec(request.query);
      expect(block?.[1]?.trim().split(/\s+/)).toEqual(['id', 'verseId', 'lastActivityAt']);
    }
  });

  it('rejects a tie page that is not id-ordered', async () => {
    const rows: FakeVerse[] = [
      { ...buildDataset()[0]!, id: '421614-10', verseId: '10', lastActivityAt: '100' },
      { ...buildDataset()[0]!, id: '421614-9', verseId: '9', lastActivityAt: '100' },
    ];
    const unordered = await startFakeGraph((variables, query) => ({
      body: {
        data: {
          verses: (variables.ts === undefined ? rows : [...rows].reverse()).map((row) =>
            pickRequested(query, row),
          ),
          _meta: { block: { number: '1' } },
        },
      },
    }));
    try {
      const reader = createGraphReader(loadConfig(envPointingAt(unordered.url)));
      await expect(
        (async () => {
          for await (const _page of reader.fetchVerseIds!(421614, 0n, '', 2)) {
            // drain
          }
        })(),
      ).rejects.toThrow(/not id-ordered/);
    } finally {
      await unordered.close();
    }
  });
});

describe('createGraphReader / fetchVersesByIds', () => {
  const dataset = buildDataset();
  let graph: FakeGraph;

  beforeAll(async () => {
    graph = await startFakeGraph((variables, query) => ({
      body: {
        data: {
          verses: dataset
            .filter((row) =>
              (variables.ids as string[]).some((id) => BigInt(id) === BigInt(row.verseId)),
            )
            .slice(0, Number(variables.first))
            .map((row) => pickRequested(query, row)),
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
    // The chain id is the requested chain at this entry point too: a hardcoded
    // constant or a wrong second argument cannot hide behind fetchChangedVerses.
    expect(page.verses.every((row) => row.chainId === 421614)).toBe(true);
    const otherChain = await reader.fetchVersesByIds(84532, [1n]);
    expect(otherChain.verses[0]?.chainId).toBe(84532);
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

describe('createGraphReader / treasury event feed', () => {
  type EventRow = { verseId: string | null; seq: string };
  const feed: Record<'deployments' | 'activities' | 'claims', EventRow[]> = {
    deployments: [{ verseId: '9', seq: '99' }],
    activities: [
      { verseId: '7', seq: '100' },
      { verseId: '8', seq: '101' },
      { verseId: null, seq: '102' },
    ],
    claims: [{ verseId: '7', seq: '103' }],
  };
  const roots = {
    deployments: 'governorDeployments',
    activities: 'treasuryActivities',
    claims: 'governanceRewardClaims',
  } as const;
  const cursors = (seq = 0n) => ({
    deployments: seq,
    activities: seq,
    claims: seq,
  });
  let graph: FakeGraph;

  beforeAll(async () => {
    graph = await startFakeGraph((variables, query) => {
      if (query.includes('TreasuryHead')) {
        return {
          body: {
            data: { _meta: { block: { number: 1000 }, deployment: 'QmTest' } },
          },
        };
      }
      const root = query.includes('governorDeployments')
        ? 'deployments'
        : query.includes('treasuryActivities')
          ? 'activities'
          : 'claims';
      const seq = BigInt(variables.seq as string);
      const first = Number(variables.first);
      const rows = feed[root].filter((row) => BigInt(row.seq) > seq);
      return { body: { data: { [roots[root]]: rows.slice(0, first) } } };
    });
  });

  afterAll(async () => {
    await graph.close();
  });

  it('reads each root independently, drops null verse ids, dedupes and advances per-feed seq cursors', async () => {
    const reader = createGraphReader(loadConfig(envPointingAt(graph.url)));

    const page = await reader.fetchTreasuryEvents(421614, cursors(90n), 10);

    // Three independent requests: a shared page/first made one root's truncation
    // able to jump another root past its unread rows.
    expect(graph.requests).toHaveLength(3);
    const queries = graph.requests.map((request) => request.query).join('\n');
    expect(queries).toContain('governorDeployments');
    expect(queries).toContain('treasuryActivities');
    expect(queries).toContain('governanceRewardClaims');
    expect(queries).toContain('seq_gt: $seq');
    expect(queries).toContain('orderBy: seq');
    expect(queries).toContain('kind_in: ["income", "spend", "sync"]');
    // 7 appears in both feeds, 8 and the deployment verse 9 once; the null
    // verse activity row is skipped.
    expect(page.verseIds.map((id) => id.toString()).sort()).toEqual(['7', '8', '9']);
    expect(page.events).toBe(5);
    // Exclusive seq cursors: the last consumed event of each feed.
    expect(page.cursors).toEqual({
      deployments: 99n,
      activities: 102n,
      claims: 103n,
    });
  });

  it('keeps each cursor when all feeds are caught up', async () => {
    const reader = createGraphReader(loadConfig(envPointingAt(graph.url)));

    const page = await reader.fetchTreasuryEvents(421614, cursors(200n), 10);

    expect(page.verseIds).toEqual([]);
    expect(page.events).toBe(0);
    expect(page.cursors).toEqual(cursors(200n));
  });

  it('keeps each feed cursor independent when one page is capped', async () => {
    const split = await startFakeGraph((variables, query) => {
      if (query.includes('governorDeployments')) {
        return {
          body: {
            data: {
              governorDeployments: [
                { verseId: '1', seq: '100' },
                { verseId: '2', seq: '101' },
              ],
            },
          },
        };
      }
      if (query.includes('treasuryActivities')) {
        return {
          body: { data: { treasuryActivities: [{ verseId: '3', seq: '5000' }] } },
        };
      }
      return { body: { data: { governanceRewardClaims: [] } } };
    });
    try {
      const reader = createGraphReader(loadConfig(envPointingAt(split.url)));
      const page = await reader.fetchTreasuryEvents(421614, cursors(0n), 2);

      // The deployment page is capped at 2 while the activity feed is at 5000.
      // A shared cursor would lose the deployment rows after 101.
      expect(page.cursors.deployments).toBe(101n);
      expect(page.cursors.activities).toBe(5000n);
    } finally {
      await split.close();
    }
  });

  it('reads the head block and deployment id', async () => {
    const reader = createGraphReader(loadConfig(envPointingAt(graph.url)));
    expect(await reader.fetchTreasuryHead(421614)).toEqual({
      block: 1000n,
      deployment: 'QmTest',
    });
  });

  it('fetches the head and all three feed pages in one request', async () => {
    const combined = await startFakeGraph((_variables, query) => {
      expect(query).toContain('TreasuryFeed');
      return {
        body: {
          data: {
            governorDeployments: [{ verseId: '9', seq: '99' }],
            treasuryActivities: [
              { verseId: '7', seq: '100' },
              { verseId: null, seq: '101' },
              { verseId: '7', seq: '102' },
            ],
            governanceRewardClaims: [{ verseId: '8', seq: '103' }],
            _meta: { block: { number: 1000 }, deployment: 'QmTest' },
          },
        },
      };
    });
    try {
      const reader = createGraphReader(loadConfig(envPointingAt(combined.url)));
      expect(reader.fetchTreasuryFeed).toBeDefined();
      const result = await reader.fetchTreasuryFeed!(421614, cursors(90n), 10);

      expect(combined.requests).toHaveLength(1);
      expect(combined.requests[0]?.variables).toEqual({
        depSeq: '90',
        actSeq: '90',
        claimSeq: '90',
        first: 10,
      });
      expect(result.head).toEqual({ block: 1000n, deployment: 'QmTest' });
      expect(result.page.verseIds.map((id) => id.toString()).sort()).toEqual(['7', '8', '9']);
      expect(result.page.events).toBe(5);
      expect(result.page.cursors).toEqual({
        deployments: 99n,
        activities: 102n,
        claims: 103n,
      });
    } finally {
      await combined.close();
    }
  });

  it('fails the combined feed when the meta is missing', async () => {
    const noMeta = await startFakeGraph(() => ({
      body: {
        data: {
          governorDeployments: [],
          treasuryActivities: [],
          governanceRewardClaims: [],
        },
      },
    }));
    try {
      const reader = createGraphReader(loadConfig(envPointingAt(noMeta.url)));
      await expect(reader.fetchTreasuryFeed!(421614, cursors(0n), 10)).rejects.toThrow(
        '_meta.block.number/deployment',
      );
    } finally {
      await noMeta.close();
    }
  });

  it('fails visibly when the head meta is missing', async () => {
    const noMeta = await startFakeGraph(() => ({ body: { data: {} } }));
    try {
      const reader = createGraphReader(loadConfig(envPointingAt(noMeta.url)));
      await expect(reader.fetchTreasuryHead(421614)).rejects.toThrow(
        '_meta.block.number/deployment',
      );
    } finally {
      await noMeta.close();
    }
  });
});

// ---------------------------------------------------------------------------
// Postgres-backed stores (watermark / dirty / heartbeat)
// ---------------------------------------------------------------------------

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';
const itDb = it.skipIf(!databaseUrl);

describe.skipIf(!databaseUrl)('watermark store (sync_state)', () => {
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
    await pool.query('TRUNCATE sync_state, dirty, service_heartbeat');
  });

  afterAll(async () => {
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
    }>(
      'SELECT scanned_through_ts, scanned_through_block FROM sync_state WHERE chain_id = $1',
      [421614],
    );
    expect(rows[0]?.scanned_through_ts).toBe('1000');
    expect(rows[0]?.scanned_through_block).toBe('55001');
    // scanned advances must not touch the watermark
    expect((await store.readWatermark(421614))?.lastActivityTs).toBe(10n);
  });

  function spyPool(target: Pool) {
    const calls: Array<{ rowCount: number | null }> = [];
    const wrapped = {
      async query(...args: Parameters<Pool['query']>) {
        const result = await (
          target.query as (
            ...queryArgs: unknown[]
          ) => Promise<{ rowCount: number | null; rows: unknown[] }>
        )(...args);
        calls.push({ rowCount: result.rowCount });
        return result;
      },
    } as unknown as Pool;
    return { pool: wrapped, calls };
  }

  async function seedSyncState(
    chainId: number,
    ts: bigint,
    verseId: bigint | null,
    scannedTs: bigint,
    block: bigint,
  ) {
    await pool.query(
      `INSERT INTO sync_state
         (chain_id, last_activity_ts, last_activity_verse, scanned_through_ts, scanned_through_block, updated_at)
       VALUES ($1, $2, $3, $4, $5, '2025-01-01T00:00:00.000Z')`,
      [
        chainId,
        ts.toString(),
        verseId === null ? null : verseId.toString(),
        scannedTs.toString(),
        block.toString(),
      ],
    );
  }

  async function snapshotSyncState(chainId: number) {
    const { rows } = await pool.query<{
      last_activity_ts: string;
      last_activity_verse: string | null;
      scanned_through_ts: string;
      scanned_through_block: string;
      updated_at: string;
      ctid: string;
    }>(
      `SELECT last_activity_ts::text, last_activity_verse::text,
              scanned_through_ts::text, scanned_through_block::text,
              updated_at::text, ctid::text
       FROM sync_state WHERE chain_id = $1`,
      [chainId],
    );
    return rows[0];
  }

  itDb('returns watermark in 1 RTT on insert/advance and 2 RTT on no-advance', async () => {
    const spy = spyPool(pool);
    const store = createWatermarkStore(spy.pool);
    const maxVerseId = (1n << 256n) - 1n;

    expect(await store.advanceWatermark(421614, 100n, 5n)).toEqual({
      lastActivityTs: 100n,
      lastActivityVerse: 5n,
    });
    expect(spy.calls).toEqual([{ rowCount: 1 }]);

    spy.calls.length = 0;
    expect(await store.advanceWatermark(421614, 101n, maxVerseId)).toEqual({
      lastActivityTs: 101n,
      lastActivityVerse: maxVerseId,
    });
    expect(spy.calls).toEqual([{ rowCount: 1 }]);

    spy.calls.length = 0;
    expect(await store.advanceWatermark(421614, 101n, maxVerseId)).toEqual({
      lastActivityTs: 101n,
      lastActivityVerse: maxVerseId,
    });
    expect(spy.calls).toEqual([{ rowCount: 0 }, { rowCount: 1 }]);

    await pool.query('TRUNCATE sync_state');
    await seedSyncState(421614, 100n, null, 100n, 1000n);

    spy.calls.length = 0;
    expect(await store.advanceWatermark(421614, 99n, 999n)).toEqual({
      lastActivityTs: 100n,
      lastActivityVerse: null,
    });
    expect(spy.calls).toEqual([{ rowCount: 0 }, { rowCount: 1 }]);

    spy.calls.length = 0;
    expect(await store.advanceWatermark(421614, 100n, 0n)).toEqual({
      lastActivityTs: 100n,
      lastActivityVerse: 0n,
    });
    expect(spy.calls).toEqual([{ rowCount: 1 }]);
  });

  itDb('reads the committed winner when a concurrent insert wins the conflict', async () => {
    const holder = await pool.connect();
    const spy = spyPool(pool);
    const store = createWatermarkStore(spy.pool);
    try {
      await holder.query('BEGIN');
      await holder.query(
        `INSERT INTO sync_state
           (chain_id, last_activity_ts, last_activity_verse, scanned_through_ts, scanned_through_block, updated_at)
         VALUES ($1, $2, $3, 0, 0, now())`,
        [421614, '200', '10'],
      );
      const loser = store.advanceWatermark(421614, 100n, 5n);
      const deadline = Date.now() + 2_000;
      let waiting = false;
      while (Date.now() < deadline) {
        const { rows } = await pool.query<{ count: string }>(
          `SELECT count(*)::text AS count
           FROM pg_locks
           WHERE NOT granted`,
        );
        if (Number(rows[0]?.count ?? '0') > 0) {
          waiting = true;
          break;
        }
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      expect(waiting).toBe(true);
      await holder.query('COMMIT');
      expect(await loser).toEqual({ lastActivityTs: 200n, lastActivityVerse: 10n });
      expect(spy.calls).toEqual([{ rowCount: 0 }, { rowCount: 1 }]);
    } finally {
      await holder.query('ROLLBACK').catch(() => {});
      holder.release();
    }
  });

  itDb(
    'advanceProgress covers cold insert, partial, dual, and no-advance replay in 1 RTT',
    async () => {
      const spy = spyPool(pool);
      const store = createWatermarkStore(spy.pool);
      expect(store.advanceProgress).toBeDefined();
      const advanceProgress = store.advanceProgress!;

      // Cold insert
      await advanceProgress(421614, 100n, 5n, 100n, 1000n);
      expect(spy.calls).toEqual([{ rowCount: 1 }]);
      expect(await snapshotSyncState(421614)).toMatchObject({
        last_activity_ts: '100',
        last_activity_verse: '5',
        scanned_through_ts: '100',
        scanned_through_block: '1000',
      });

      // Watermark-only advance
      await pool.query('TRUNCATE sync_state');
      await seedSyncState(421614, 100n, 5n, 100n, 1000n);
      let before = await snapshotSyncState(421614);
      spy.calls.length = 0;
      await advanceProgress(421614, 101n, 1n, 100n, 1000n);
      let after = await snapshotSyncState(421614);
      expect(spy.calls).toEqual([{ rowCount: 1 }]);
      expect(after?.updated_at).not.toBe(before?.updated_at);
      expect(after?.ctid).not.toBe(before?.ctid);
      expect(after).toMatchObject({
        last_activity_ts: '101',
        last_activity_verse: '1',
        scanned_through_ts: '100',
        scanned_through_block: '1000',
      });

      // Scanned-only advance
      await pool.query('TRUNCATE sync_state');
      await seedSyncState(421614, 100n, 5n, 100n, 1000n);
      before = await snapshotSyncState(421614);
      spy.calls.length = 0;
      await advanceProgress(421614, 100n, 5n, 100n, 1001n);
      after = await snapshotSyncState(421614);
      expect(spy.calls).toEqual([{ rowCount: 1 }]);
      expect(after?.updated_at).not.toBe(before?.updated_at);
      expect(after?.ctid).not.toBe(before?.ctid);
      expect(after).toMatchObject({
        last_activity_ts: '100',
        last_activity_verse: '5',
        scanned_through_ts: '100',
        scanned_through_block: '1001',
      });

      // Dual advance
      await pool.query('TRUNCATE sync_state');
      await seedSyncState(421614, 100n, 5n, 100n, 1000n);
      before = await snapshotSyncState(421614);
      spy.calls.length = 0;
      await advanceProgress(421614, 101n, 2n, 101n, 1001n);
      after = await snapshotSyncState(421614);
      expect(spy.calls).toEqual([{ rowCount: 1 }]);
      expect(after?.updated_at).not.toBe(before?.updated_at);
      expect(after?.ctid).not.toBe(before?.ctid);
      expect(after).toMatchObject({
        last_activity_ts: '101',
        last_activity_verse: '2',
        scanned_through_ts: '101',
        scanned_through_block: '1001',
      });

      // No-advance replay (exact and strictly older) leaves updated_at and ctid untouched
      await pool.query('TRUNCATE sync_state');
      await seedSyncState(421614, 100n, 5n, 100n, 1000n);
      before = await snapshotSyncState(421614);
      spy.calls.length = 0;
      await advanceProgress(421614, 100n, 5n, 100n, 1000n);
      await advanceProgress(421614, 99n, 999n, 99n, 9999n);
      after = await snapshotSyncState(421614);
      expect(spy.calls).toEqual([{ rowCount: 0 }, { rowCount: 0 }]);
      expect(after?.updated_at).toBe(before?.updated_at);
      expect(after?.ctid).toBe(before?.ctid);
      expect(after).toMatchObject({
        last_activity_ts: '100',
        last_activity_verse: '5',
        scanned_through_ts: '100',
        scanned_through_block: '1000',
      });
    },
  );

  itDb(
    'advanceProgress handles null last_activity_verse, wide uint256 verseId, and chain isolation',
    async () => {
      const spy = spyPool(pool);
      const store = createWatermarkStore(spy.pool);
      const advanceProgress = store.advanceProgress!;
      const lowVerse = (1n << 256n) - 3n;
      const midVerse = (1n << 256n) - 2n;
      const maxVerse = (1n << 256n) - 1n;

      await seedSyncState(421614, 100n, null, 100n, 1000n);
      await seedSyncState(84532, 50n, 1n, 50n, 500n);
      let before = await snapshotSyncState(421614);
      spy.calls.length = 0;

      // Older watermark with stale scanned keeps null and skips update
      await advanceProgress(421614, 99n, 999n, 100n, 1000n);
      let after = await snapshotSyncState(421614);
      expect(spy.calls).toEqual([{ rowCount: 0 }]);
      expect(after?.last_activity_verse).toBeNull();
      expect(after?.updated_at).toBe(before?.updated_at);
      expect(after?.ctid).toBe(before?.ctid);

      // Older watermark with newer scanned keeps null while advancing scanned
      spy.calls.length = 0;
      await advanceProgress(421614, 99n, 999n, 100n, 1001n);
      after = await snapshotSyncState(421614);
      expect(spy.calls).toEqual([{ rowCount: 1 }]);
      expect(after).toMatchObject({
        last_activity_ts: '100',
        last_activity_verse: null,
        scanned_through_ts: '100',
        scanned_through_block: '1001',
      });

      // Same ts with null verse fills verse (even 0n) without moving scanned backwards
      spy.calls.length = 0;
      await advanceProgress(421614, 100n, 0n, 99n, 9999n);
      after = await snapshotSyncState(421614);
      expect(spy.calls).toEqual([{ rowCount: 1 }]);
      expect(after).toMatchObject({
        last_activity_ts: '100',
        last_activity_verse: '0',
        scanned_through_ts: '100',
        scanned_through_block: '1001',
      });

      // Wide uint256 tie-break precision
      await advanceProgress(421614, 200n, midVerse, 200n, 2000n);
      before = await snapshotSyncState(421614);
      spy.calls.length = 0;
      await advanceProgress(421614, 200n, lowVerse, 200n, 1999n);
      after = await snapshotSyncState(421614);
      expect(spy.calls).toEqual([{ rowCount: 0 }]);
      expect(after?.last_activity_verse).toBe(midVerse.toString());
      expect(after?.updated_at).toBe(before?.updated_at);
      expect(after?.ctid).toBe(before?.ctid);

      spy.calls.length = 0;
      await advanceProgress(421614, 200n, maxVerse, 200n, 2000n);
      after = await snapshotSyncState(421614);
      expect(spy.calls).toEqual([{ rowCount: 1 }]);
      expect(after).toMatchObject({
        last_activity_ts: '200',
        last_activity_verse: maxVerse.toString(),
        scanned_through_ts: '200',
        scanned_through_block: '2000',
      });

      // Other chain untouched
      expect(await snapshotSyncState(84532)).toMatchObject({
        last_activity_ts: '50',
        last_activity_verse: '1',
        scanned_through_ts: '50',
        scanned_through_block: '500',
      });
    },
  );
});

describe.skipIf(!databaseUrl)('dirty store', () => {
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
    await pool.query('TRUNCATE sync_state, dirty, service_heartbeat');
  });

  afterAll(async () => {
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

  itDb(
    'takeDirty can exclude chains a caller cannot serve, leaving their rows untouched',
    async () => {
      const store = createDirtyStore(pool);
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       VALUES ($1, 1, 'structure', 0, now() - interval '1 hour'),
              ($1, 2, 'structure', 0, now() - interval '1 hour'),
              ($2, 3, 'structure', 0, now()),
              ($2, 4, 'structure', 0, now())`,
        [421614, 84532],
      );

      // The older backlog belongs to the chain that cannot answer this round.
      expect((await store.takeDirty('structure', 10)).map((row) => row.chainId)).toEqual([
        421614, 421614, 84532, 84532,
      ]);
      expect(
        (await store.takeDirty('structure', 10, { excludeChainIds: [421614] })).map(
          (row) => row.chainId,
        ),
      ).toEqual([84532, 84532]);

      // Excluded rows are not consumed: no attempt, same schedule, still taken
      // once the exclusion is lifted.
      const left = await store.takeDirty('structure', 10, { excludeChainIds: [84532] });
      expect(left.map((row) => `${row.chainId}:${row.verseId}`)).toEqual(['421614:1', '421614:2']);
      expect(left.every((row) => row.attempts === 0)).toBe(true);
    },
  );

  itDb(
    'getDirty returns a due primary-key row and null when missing, backed off, or exhausted',
    async () => {
      const store = createDirtyStore(pool);
      const wideVerseId = (1n << 255n) + 7n;
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at, last_error)
         VALUES ($1, $2::numeric, 'structure', 2, now() - interval '1 second', 'transient'),
                ($1, 2, 'structure', 1, now() + interval '1 hour', 'backoff'),
                ($1, 3, 'structure', 5, now() - interval '1 second', 'exhausted')`,
        [421614, wideVerseId.toString()],
      );

      const due = await store.getDirty?.(421614, wideVerseId, 'structure');
      expect(due).toMatchObject({
        chainId: 421614,
        verseId: wideVerseId,
        lane: 'structure',
        attempts: 2,
        lastError: 'transient',
      });
      expect(await store.getDirty?.(421614, wideVerseId, 'price')).toBeNull();
      expect(await store.getDirty?.(84532, wideVerseId, 'structure')).toBeNull();
      expect(await store.getDirty?.(421614, 2n, 'structure')).toBeNull();
      expect(await store.getDirty?.(421614, 3n, 'structure')).toBeNull();
      expect(await store.getDirty?.(421614, 99n, 'structure')).toBeNull();
    },
  );

  itDb(
    'enqueue-or-revive inserts missing rows, revives exhausted ones, and keeps healthy backoff',
    async () => {
      const store = createDirtyStore(pool);
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       VALUES ($1, 1, 'treasury', 1, now() + interval '1 hour'),
              ($1, 2, 'treasury', 5, now() + interval '1 hour')`,
        [421614],
      );

      await store.enqueueOrReviveDirty?.([
        { chainId: 421614, verseId: 1n, lane: 'treasury' }, // healthy: unchanged
        { chainId: 421614, verseId: 2n, lane: 'treasury' }, // exhausted: revived
        { chainId: 421614, verseId: 3n, lane: 'treasury' }, // missing: inserted
        { chainId: 421614, verseId: 1n, lane: 'treasury' }, // duplicate: deduped
      ]);

      const { rows } = await pool.query<{
        verse_id: string;
        attempts: number;
        due: boolean;
      }>(
        `SELECT verse_id::text AS verse_id, attempts, next_attempt_at <= now() AS due
       FROM dirty ORDER BY verse_id`,
      );
      expect(rows).toEqual([
        { verse_id: '1', attempts: 1, due: false },
        { verse_id: '2', attempts: 0, due: true },
        { verse_id: '3', attempts: 0, due: true },
      ]);
    },
  );

  it('orders enqueueOrReviveDirty rows by primary key and chunks at 1000 refs', async () => {
    const calls: unknown[][] = [];
    const fakePool = {
      async query(_text: string, params: unknown[]) {
        calls.push(params);
        return { rows: [], rowCount: 0 };
      },
    } as unknown as Pool;
    const store = createDirtyStore(fakePool);
    const many: { chainId: number; verseId: bigint; lane: 'structure' | 'treasury' }[] = Array.from(
      { length: 1_005 },
      (_, index) => ({
        chainId: index % 2 === 0 ? 421614 : 84532,
        verseId: BigInt(1_005 - index),
        lane: 'treasury',
      }),
    );
    many.push(
      { chainId: 421614, verseId: 5n, lane: 'structure' },
      { chainId: 421614, verseId: 5n, lane: 'treasury' },
    );

    await store.enqueueOrReviveDirty?.(many);

    expect(calls).toHaveLength(2);
    // First chunk has 1000 refs × 3 params + 1 attempt cap; second has the remainder.
    expect(calls[0]).toHaveLength(1_000 * 3 + 1);
    expect(calls[1]).toHaveLength(6 * 3 + 1);
    expect(calls[0]!.slice(0, 6)).toEqual([84532, '2', 'treasury', 84532, '4', 'treasury']);
    const tailParams = calls[1]!.slice(0, -1);
    expect(tailParams.slice(-6)).toEqual([421614, '1003', 'treasury', 421614, '1005', 'treasury']);
  });

  itDb('stamps new invalidations and clears only rows the settle can cover', async () => {
    const store = createDirtyStore(pool);
    await pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at, invalidated_at)
       VALUES ($1, 31, 'treasury', 1, now() + interval '1 hour', now() - interval '1 hour'),
              ($1, 32, 'treasury', 1, now() + interval '1 hour', now() - interval '1 hour')`,
      [421614],
    );

    // A new upstream event re-stamps verse 31 but keeps its backoff; the plain
    // enqueue on 32 is a same-fault retry and must not re-stamp it.
    await store.invalidateDirty([{ chainId: 421614, verseId: 31n, lane: 'treasury' }]);
    await store.enqueueDirty(421614, 32n, 'treasury');

    const { rows } = await pool.query<{ verse_id: string; attempts: number; fresh: boolean }>(
      `SELECT verse_id::text AS verse_id, attempts,
              invalidated_at > now() - interval '1 minute' AS fresh
       FROM dirty ORDER BY verse_id`,
    );
    expect(rows).toEqual([
      { verse_id: '31', attempts: 1, fresh: true },
      { verse_id: '32', attempts: 1, fresh: false },
    ]);

    // A settle stamp older than 31's invalidation may only drop 32.
    const clock = await pool.query<{ at: Date }>(`SELECT now() - interval '30 seconds' AS at`);
    await store.clearDirty(
      [
        { chainId: 421614, verseId: 31n, lane: 'treasury' },
        { chainId: 421614, verseId: 32n, lane: 'treasury' },
      ],
      clock.rows[0]!.at,
    );
    const left = await pool.query<{ verse_id: string }>(
      `SELECT verse_id::text AS verse_id FROM dirty ORDER BY verse_id`,
    );
    expect(left.rows.map((row) => row.verse_id)).toEqual(['31']);
  });

  itDb('keeps an exhausted row dead on plain enqueue and requeues it explicitly', async () => {
    const store = createDirtyStore(pool, { backoffMsAt: () => 0 });
    await store.enqueueDirty(421614, 12n, 'structure');
    for (let attempt = 1; attempt <= 5; attempt++) {
      const rows = await store.takeDirty('structure', 10);
      expect(rows).toHaveLength(1);
      await store.markDirtyFailed(rows, `failure ${attempt}`);
    }
    expect(await store.takeDirty('structure', 10)).toEqual([]); // at the cap

    await store.enqueueDirty(421614, 12n, 'structure');
    expect(await store.takeDirty('structure', 10)).toEqual([]); // still at the cap

    await requeueDirty(store, 421614, 12n, 'structure');
    const [revived] = await store.takeDirty('structure', 10);
    expect(revived?.verseId).toBe(12n);
    expect(revived?.attempts).toBe(0);
  });

  itDb('requeueDirty falls back to revive+enqueue without the batch upsert', async () => {
    const base = createDirtyStore(pool);
    const fallback = { ...base, enqueueOrReviveDirty: undefined };
    await pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       VALUES ($1, 21, 'structure', 5, now() + interval '1 hour'),
              ($1, 22, 'structure', 2, now() + interval '1 hour')`,
      [421614],
    );

    await requeueDirty(fallback, 421614, 21n, 'structure'); // exhausted: revive
    await requeueDirty(fallback, 421614, 22n, 'structure'); // healthy: keep backoff
    await requeueDirty(fallback, 421614, 23n, 'structure'); // missing: insert

    const { rows } = await pool.query<{
      verse_id: string;
      attempts: number;
      due: boolean;
    }>(
      `SELECT verse_id::text AS verse_id, attempts, next_attempt_at <= now() AS due
       FROM dirty ORDER BY verse_id`,
    );
    expect(rows).toEqual([
      { verse_id: '21', attempts: 0, due: true },
      { verse_id: '22', attempts: 2, due: false },
      { verse_id: '23', attempts: 0, due: true },
    ]);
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

  itDb('doubles the default backoff with every failed attempt: 30s, 60s, 120s', async () => {
    const store = createDirtyStore(pool);
    await store.enqueueDirty(421614, 10n, 'price');

    // Hand-derived from the default schedule (30 s base, doubling per failure). The ±5 s
    // band absorbs the time spent before the read and the host's wall-clock steps; the
    // linear schedule (30/60/90) and a one-step shift (60/120/240) both fall outside it.
    for (const { attempt, seconds } of [
      { attempt: 1, seconds: 30 },
      { attempt: 2, seconds: 60 },
      { attempt: 3, seconds: 120 },
    ]) {
      const [row] = await store.takeDirty('price', 10);
      expect(row?.attempts).toBe(attempt - 1);
      await store.markDirtyFailed([row!], `failure ${attempt}`);

      const { rows } = await pool.query<{ attempts: number; seconds: number }>(
        `SELECT attempts, floor(extract(epoch FROM next_attempt_at - now()))::int AS seconds
         FROM dirty WHERE chain_id = $1 AND verse_id = $2`,
        [421614, '10'],
      );
      expect(rows[0]?.attempts).toBe(attempt);
      expect(rows[0]?.seconds).toBeGreaterThanOrEqual(seconds - 5);
      expect(rows[0]?.seconds).toBeLessThanOrEqual(seconds + 5);

      // The backoff has elapsed: the row is due again with its counter kept.
      await pool.query("UPDATE dirty SET next_attempt_at = now() - interval '1 second'");
    }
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

describe.skipIf(!databaseUrl)('beatHeartbeat (service_heartbeat)', () => {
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
    await pool.query('TRUNCATE sync_state, dirty, service_heartbeat');
  });

  afterAll(async () => {
    await pool.end();
  });

  itDb('upserts a single row per service id and refreshes beat_at', async () => {
    await beatHeartbeat(pool);
    // Park the first beat an hour in the past: the next beat must move beat_at off
    // that value. Compared inside one statement, so a wall-clock step between the
    // two beats cannot fake (or break) the refresh.
    await pool.query("UPDATE service_heartbeat SET beat_at = now() - interval '1 hour'");
    await beatHeartbeat(pool, { note: 'structure round done' });

    const { rows } = await pool.query<{ id: string; fresh: boolean; note: string | null }>(
      `SELECT id, note, beat_at > now() - interval '30 minutes' AS fresh FROM service_heartbeat`,
    );
    expect(rows).toHaveLength(1);
    expect(rows[0]?.id).toBe('worker');
    expect(rows[0]?.note).toBe('structure round done');
    expect(rows[0]?.fresh).toBe(true);
  });

  itDb('keeps distinct ids on separate rows', async () => {
    await beatHeartbeat(pool, { id: 'worker', note: 'a' });
    await beatHeartbeat(pool, { id: 'backfill', note: 'b' });

    const { rows } = await pool.query<{ id: string }>('SELECT id FROM service_heartbeat');
    expect(rows.map((row) => row.id).sort()).toEqual(['backfill', 'worker']);
  });
});

describe.skipIf(!databaseUrl)('advanceHourBucketThrough (hour_bucket_state)', () => {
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
    await pool.query('TRUNCATE hour_bucket_state');
  });

  afterAll(async () => {
    await pool.end();
  });

  itDb(
    'skips equal and regressing cursors without touching updated_at or ctid and advances newer ones',
    async () => {
      const rowCounts: Array<number | null> = [];
      const trackedPool = {
        query: async (text: string, values?: unknown[]) => {
          const result = await pool.query(text, values);
          rowCounts.push(result.rowCount);
          return result;
        },
      } as unknown as Pool;
      const readState = async () =>
        (
          await pool.query<{ through_hour: string; updated_at: string; ctid: string }>(
            `SELECT through_hour::text AS through_hour, updated_at::text AS updated_at, ctid::text AS ctid
             FROM hour_bucket_state WHERE chain_id = $1`,
            [421614],
          )
        ).rows[0]!;

      await advanceHourBucketThrough(trackedPool, 421614, 1000n);
      expect(rowCounts.at(-1)).toBe(1);

      await pool.query(
        "UPDATE hour_bucket_state SET updated_at = now() - interval '1 minute' WHERE chain_id = $1",
        [421614],
      );
      const baseline = await readState();

      await advanceHourBucketThrough(trackedPool, 421614, 1000n);
      expect(rowCounts.at(-1)).toBe(0);
      expect(await readState()).toEqual(baseline);

      await advanceHourBucketThrough(trackedPool, 421614, 500n);
      expect(rowCounts.at(-1)).toBe(0);
      expect(await readState()).toEqual(baseline);

      await advanceHourBucketThrough(trackedPool, 421614, 1500n);
      expect(rowCounts.at(-1)).toBe(1);
      const advanced = await readState();
      expect(advanced.through_hour).toBe('1500');
      expect(advanced.updated_at).not.toBe(baseline.updated_at);
      expect(advanced.ctid).not.toBe(baseline.ctid);
    },
  );
});

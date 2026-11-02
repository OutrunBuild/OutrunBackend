// Runtime assembly contract: the governor port must use the Graph entity
// primary key ("{chainId}-{verseId}") rather than an unindexed verseId filter,
// and the lane options must come from the checked-in config/chains.json (the
// same deployment manifest the rest of the service validates).
import { createServer, type Server } from 'node:http';

import { Pool } from 'pg';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { isAddress } from 'viem';

import {
  DB_CONNECTION_TIMEOUT_MS,
  DB_LONG_STATEMENT_TIMEOUT_MS,
  DB_STATEMENT_TIMEOUT_MS,
  createDatabasePool,
  queryLong,
} from '../src/db.ts';
import {
  createGraphGovernorReader,
  laneChainOptions,
  readChainEntries,
} from '../src/runtime.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';
const CHAIN_A = 421614;
const GOVERNOR = '0x00000000000000000000000000000000000000e0';
const ZERO = '0x0000000000000000000000000000000000000000';

type Captured = { query: string; variables: Record<string, unknown> };

type FakeGraph = {
  url: string;
  captured: Captured[];
  respond: { data: unknown } | { errors: { message: string }[] };
  close(): Promise<void>;
};

async function startFakeGraph(): Promise<FakeGraph> {
  const captured: Captured[] = [];
  const fake: FakeGraph = {
    url: '',
    captured,
    respond: { data: {} },
    async close() {
      await new Promise<void>((resolve, reject) =>
        server.close((error) => (error === undefined ? resolve() : reject(error))),
      );
    },
  };
  const server: Server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', (chunk: Buffer) => chunks.push(chunk));
    req.on('end', () => {
      captured.push(JSON.parse(Buffer.concat(chunks).toString('utf8')) as Captured);
      res.setHeader('content-type', 'application/json');
      res.end(JSON.stringify(fake.respond));
    });
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  if (address === null || typeof address === 'string') {
    throw new Error('fake graph did not return an ephemeral port');
  }
  fake.url = `http://127.0.0.1:${address.port}/graphql`;
  return fake;
}

describe('runtime governor reader', () => {
  let graph: FakeGraph;

  beforeAll(async () => {
    graph = await startFakeGraph();
  });

  afterAll(async () => {
    await graph.close();
  });

  it('reads the governor by the entity primary key id', async () => {
    graph.captured.length = 0;
    graph.respond = { data: { verse: { governor: GOVERNOR } } };
    const reader = createGraphGovernorReader({ subgraphUrls: { [CHAIN_A]: graph.url } });

    const resolved = await reader.resolveGovernor(CHAIN_A, 7n);

    expect(resolved).toBe(GOVERNOR.toLowerCase());
    expect(graph.captured).toHaveLength(1);
    expect(graph.captured[0]?.query).toContain('verse(id: $id)');
    expect(graph.captured[0]?.variables).toEqual({ id: `${String(CHAIN_A)}-7` });
  });

  it('treats a zero address as "no governor yet" and a Graph error as a failure', async () => {
    graph.respond = { data: { verse: { governor: ZERO } } };
    const reader = createGraphGovernorReader({ subgraphUrls: { [CHAIN_A]: graph.url } });
    expect(await reader.resolveGovernor(CHAIN_A, 1n)).toBeNull();

    graph.respond = { errors: [{ message: 'unknown field governor' }] };
    await expect(reader.resolveGovernor(CHAIN_A, 1n)).rejects.toThrow(/governor query errors/);
  });
});

describe('runtime lane options', () => {
  it('maps every configured chain to its launcher and uAsset addresses', () => {
    const options = laneChainOptions(readChainEntries());
    expect(options.map((chain) => chain.chainId)).toEqual([84532, 421614, 11155111]);
    for (const chain of options) {
      expect(isAddress(chain.launcher)).toBe(true);
      expect(chain.uAssets).toHaveLength(3);
      for (const address of chain.uAssets) expect(isAddress(address)).toBe(true);
      expect(chain.rpcUrl.startsWith('https://')).toBe(true);
    }
  });
});

describe('database pool timeouts (spec §3.5)', () => {
  it('pins statement_timeout and connectionTimeoutMillis on every pool', async () => {
    const pool = createDatabasePool('postgres:///unused?host=/var/run/postgresql', 4);
    try {
      expect(DB_STATEMENT_TIMEOUT_MS).toBe(5_000);
      expect(DB_CONNECTION_TIMEOUT_MS).toBe(1_000);
      expect(pool.options.statement_timeout).toBe(DB_STATEMENT_TIMEOUT_MS);
      expect(pool.options.connectionTimeoutMillis).toBe(DB_CONNECTION_TIMEOUT_MS);
      expect(pool.options.max).toBe(4);
    } finally {
      await pool.end();
    }
  });

  it('grants the elevated statement timeout only inside the long-query helper', async () => {
    if (!databaseUrl) return;
    const pool = new Pool({ connectionString: databaseUrl });
    try {
      const during = await queryLong<{ timeout: string }>(
        pool,
        `SELECT current_setting('statement_timeout') AS timeout`,
        [],
      );
      // 120000 ms is rendered by Postgres as its canonical "2min" unit.
      expect(DB_LONG_STATEMENT_TIMEOUT_MS).toBe(120_000);
      expect(during.rows[0]?.timeout).toBe('2min');
      // SET LOCAL is transaction-scoped: the pooled session reverts.
      const after = await pool.query<{ timeout: string }>(
        `SELECT current_setting('statement_timeout') AS timeout`,
      );
      expect(after.rows[0]?.timeout).toBe('0');
    } finally {
      await pool.end();
    }
  });
});

// Runtime assembly contract: the governor port must use the Graph entity
// primary key ("{chainId}-{verseId}") rather than an unindexed verseId filter,
// and the lane options must come from the checked-in config/chains.json (the
// same deployment manifest the rest of the service validates).
import { createServer, type Server } from 'node:http';

import { Pool } from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { isAddress } from 'viem';

import {
  DB_CONNECTION_TIMEOUT_MS,
  DB_LONG_STATEMENT_TIMEOUT_MS,
  DB_STATEMENT_TIMEOUT_MS,
  createDatabasePool,
  queryLong,
} from '../src/db.ts';
import { createGraphGovernorReader, laneChainOptions, readChainEntries } from '../src/runtime.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';
const CHAIN_A = 421614;
const GOVERNOR = '0x00000000000000000000000000000000000000e0';
const ZERO = '0x0000000000000000000000000000000000000000';

type Captured = { query: string; variables: Record<string, unknown> };

type FakeResponse = { data: unknown } | { errors: { message: string }[] } | { hang: true };

type FakeGraph = {
  url: string;
  captured: Captured[];
  respond: { data: unknown } | { errors: { message: string }[] };
  /** Scripted per-request responses; falls back to `respond` when empty. */
  responses: FakeResponse[];
  /** When true the server accepts requests but never answers (hang scenario). */
  hang: boolean;
  /** When true the server answers headers but never sends the body (body-hang scenario). */
  hangBody: boolean;
  close(): Promise<void>;
};

async function startFakeGraph(): Promise<FakeGraph> {
  const captured: Captured[] = [];
  const fake: FakeGraph = {
    url: '',
    captured,
    respond: { data: {} },
    responses: [],
    hang: false,
    hangBody: false,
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
      const scripted = fake.responses.shift();
      const payload = scripted ?? fake.respond;
      if ('hang' in payload) return;
      if (fake.hang) return;
      if (fake.hangBody) {
        res.writeHead(200, { 'content-type': 'application/json' });
        // writeHead alone defers the flush until the first body chunk; force
        // the headers out so the fetch resolves and only the body hangs.
        res.flushHeaders();
        return;
      }
      res.setHeader('content-type', 'application/json');
      res.end(JSON.stringify(payload));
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

  beforeEach(() => {
    // Reset the shared fake before every test so a failed assertion cannot
    // leak scripted responses, hang flags, or captures into the next test.
    graph.captured.length = 0;
    graph.respond = { data: {} };
    graph.responses = [];
    graph.hang = false;
    graph.hangBody = false;
  });

  it('reads the governor by the entity primary key id', async () => {
    graph.captured.length = 0;
    graph.respond = { data: { verse: { governor: GOVERNOR } } };
    const reader = createGraphGovernorReader({
      subgraphUrls: { [CHAIN_A]: graph.url },
      graphRequestTimeoutMs: 15_000,
    });

    const resolved = await reader.resolveGovernor(CHAIN_A, 7n);

    expect(resolved).toBe(GOVERNOR.toLowerCase());
    expect(graph.captured).toHaveLength(1);
    expect(graph.captured[0]?.query).toContain('verse(id: $id)');
    expect(graph.captured[0]?.variables).toEqual({ id: `${String(CHAIN_A)}-7` });
  });

  it('resolves a page of governors in one request per Graph page cap', async () => {
    graph.captured.length = 0;
    graph.respond = {
      data: {
        verses: [
          { verseId: '2000', governor: GOVERNOR },
          { verseId: '3000', governor: ZERO },
        ],
      },
    };
    const reader = createGraphGovernorReader({
      subgraphUrls: { [CHAIN_A]: graph.url },
      graphRequestTimeoutMs: 15_000,
    });
    const ids = Array.from({ length: 1001 }, (_, index) => BigInt(2000 + index));

    const { resolved, failed } = await reader.resolveGovernors(CHAIN_A, ids);

    expect(failed).toBe(0);
    expect(graph.captured).toHaveLength(2);
    expect(graph.captured[0]?.query).toContain('verses(where: { id_in: $ids }');
    expect(graph.captured[0]?.variables).toMatchObject({ first: 1000 });
    expect(graph.captured[1]?.variables).toMatchObject({ first: 1 });
    expect((graph.captured[0]?.variables.ids as string[])[0]).toBe(`${CHAIN_A}-2000`);
    expect((graph.captured[0]?.variables.ids as string[])[999]).toBe(`${CHAIN_A}-2999`);
    expect(graph.captured[1]?.variables.ids).toEqual([`${CHAIN_A}-3000`]);
    expect(resolved.get('2000')).toBe(GOVERNOR.toLowerCase());
    expect(resolved.get('2999')).toBeNull();
    expect(resolved.get('3000')).toBeNull();
    expect(resolved.size).toBe(1001);
  });

  it('maps an absent verse to null and reports a malformed row', async () => {
    graph.captured.length = 0;
    graph.respond = { data: { verses: [] } };
    const reader = createGraphGovernorReader({
      subgraphUrls: { [CHAIN_A]: graph.url },
      graphRequestTimeoutMs: 15_000,
    });

    expect(await reader.resolveGovernors(CHAIN_A, [])).toEqual({
      resolved: new Map(),
      failed: 0,
    });
    expect(graph.captured).toHaveLength(0);

    expect(await reader.resolveGovernors(CHAIN_A, [7n, 8n])).toEqual({
      resolved: new Map([
        ['7', null],
        ['8', null],
      ]),
      failed: 0,
    });

    graph.respond = { data: { verses: [{ verseId: '7', governor: '0xnot-an-address' }] } };
    const malformed = await reader.resolveGovernors(CHAIN_A, [7n]);
    expect(malformed.resolved.get('7')).toBeNull();
    expect(malformed.failed).toBe(1);
    expect(malformed.failure).toMatch(/non-address/);

    graph.respond = { errors: [{ message: 'subgraph unavailable' }] };
    const unavailable = await reader.resolveGovernors(CHAIN_A, [7n, 8n]);
    expect(unavailable.failed).toBe(1);
    expect(unavailable.failure).toMatch(/subgraph unavailable/);
    expect(unavailable.resolved).toEqual(
      new Map([
        ['7', null],
        ['8', null],
      ]),
    );
  });

  it('keeps the pages that resolved when a later data page fails', async () => {
    graph.captured.length = 0;
    graph.responses = [
      { data: { verses: [{ verseId: '2000', governor: GOVERNOR }] } },
      { errors: [{ message: 'page 2 unavailable' }] },
      { data: { verses: [{ verseId: '4000', governor: ZERO }] } },
    ];
    const reader = createGraphGovernorReader({
      subgraphUrls: { [CHAIN_A]: graph.url },
      graphRequestTimeoutMs: 15_000,
    });
    const ids = Array.from({ length: 2001 }, (_, index) => BigInt(2000 + index));

    const { resolved, failed, failure } = await reader.resolveGovernors(CHAIN_A, ids);

    // A Graph error is data-level: the reader keeps going and resolves page 3.
    expect(failed).toBe(1);
    expect(failure).toMatch(/page 2 unavailable/);
    expect(graph.captured).toHaveLength(3);
    expect(resolved.get('2000')).toBe(GOVERNOR.toLowerCase());
    expect(resolved.get('3000')).toBeNull();
    expect(resolved.get('4000')).toBeNull();
    expect(resolved.size).toBe(2001);
  });

  it('stops paging after a transport failure and keeps the page already resolved', async () => {
    graph.captured.length = 0;
    graph.responses = [
      { data: { verses: [{ verseId: '2000', governor: GOVERNOR }] } },
      { hang: true },
      // Never requested if the transport failure breaks the chain: a `continue`
      // mutation would reach page 3 and resolve this governor.
      { data: { verses: [{ verseId: '4000', governor: GOVERNOR }] } },
    ];
    const reader = createGraphGovernorReader({
      subgraphUrls: { [CHAIN_A]: graph.url },
      graphRequestTimeoutMs: 50,
    });
    const ids = Array.from({ length: 2001 }, (_, index) => BigInt(2000 + index));

    const { resolved, failed, failure } = await reader.resolveGovernors(CHAIN_A, ids);

    // Page 2 times out; the transport failure breaks the chain instead of
    // burning another timeout on every remaining page.
    expect(graph.captured).toHaveLength(2);
    expect(failed).toBe(1);
    expect(failure).toMatch(/governor read for chain/);
    expect(resolved.get('2000')).toBe(GOVERNOR.toLowerCase());
    expect(resolved.get('3000')).toBeNull();
    expect(resolved.get('4000')).toBeNull();
  });

  it('treats a zero address as "no governor yet" and a Graph error as a failure', async () => {
    graph.respond = { data: { verse: { governor: ZERO } } };
    const reader = createGraphGovernorReader({
      subgraphUrls: { [CHAIN_A]: graph.url },
      graphRequestTimeoutMs: 15_000,
    });
    expect(await reader.resolveGovernor(CHAIN_A, 1n)).toBeNull();

    graph.respond = { errors: [{ message: 'unknown field governor' }] };
    await expect(reader.resolveGovernor(CHAIN_A, 1n)).rejects.toThrow(/governor query errors/);
  });

  it('fails fast when the subgraph hangs instead of pinning the caller', async () => {
    graph.hang = true;
    const reader = createGraphGovernorReader({
      subgraphUrls: { [CHAIN_A]: graph.url },
      graphRequestTimeoutMs: 50,
    });

    const startedAt = Date.now();
    await expect(reader.resolveGovernor(CHAIN_A, 1n)).rejects.toThrow(
      /governor read for chain \d+ timed out/,
    );
    // The deadline, not the runner's 5 s test timeout, must bound the wait.
    expect(Date.now() - startedAt).toBeLessThan(1_000);
  });

  it('reports a body-phase timeout as a timeout, not as non-JSON', async () => {
    graph.hangBody = true;
    const reader = createGraphGovernorReader({
      subgraphUrls: { [CHAIN_A]: graph.url },
      graphRequestTimeoutMs: 50,
    });

    await expect(reader.resolveGovernor(CHAIN_A, 1n)).rejects.toThrow(
      /governor read for chain \d+ timed out after 50ms \(HTTP 200\)/,
    );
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
      for (const url of chain.rpcUrls) expect(url.startsWith('https://')).toBe(true);
    }
  });

  // A missing UAsset.* key must fail the assembly, not silently drop the
  // asset: the filter would stop the threshold poll and leave that asset's
  // verse progress_sort permanently NULL with no log line.
  it('throws when a configured chain is missing a UAsset contract key', () => {
    const entries = readChainEntries();
    const stripped = { ...entries[0]!, contracts: { ...entries[0]!.contracts } };
    delete stripped.contracts['UAsset.UETH'];

    expect(() => laneChainOptions([stripped])).toThrow(
      `chain ${entries[0]!.chainId} missing UAsset contracts in config/chains.json: UAsset.UETH`,
    );
  });

  it('throws when a UAsset contract value is not a valid address', () => {
    const entries = readChainEntries();
    const broken = { ...entries[0]!, contracts: { ...entries[0]!.contracts } };
    broken.contracts['UAsset.UBNB'] = '0xdeadbeef';

    expect(() => laneChainOptions([broken])).toThrow(/missing UAsset contracts/);
  });
});

describe('database pool timeouts', () => {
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

  it.skipIf(!databaseUrl)(
    'grants the elevated timeout and JIT off only inside the long-query helper',
    async () => {
      const pool = new Pool({ connectionString: databaseUrl });
      try {
        const before = await pool.query<{ jit: string }>(`SELECT current_setting('jit') AS jit`);
        const during = await queryLong<{ timeout: string; jit: string }>(
          pool,
          `SELECT current_setting('statement_timeout') AS timeout,
                current_setting('jit') AS jit`,
          [],
        );
        // 120000 ms is rendered by Postgres as its canonical "2min" unit.
        expect(DB_LONG_STATEMENT_TIMEOUT_MS).toBe(120_000);
        expect(during.rows[0]?.timeout).toBe('2min');
        expect(during.rows[0]?.jit).toBe('off');
        // SET LOCAL is transaction-scoped: the pooled session reverts.
        const after = await pool.query<{ timeout: string; jit: string }>(
          `SELECT current_setting('statement_timeout') AS timeout,
                current_setting('jit') AS jit`,
        );
        expect(after.rows[0]?.timeout).toBe('0');
        // The server's own default, whatever it is: the helper must not leak off.
        expect(after.rows[0]?.jit).toBe(before.rows[0]?.jit);
      } finally {
        await pool.end();
      }
    },
  );

  it.skipIf(!databaseUrl)(
    'restores statement_timeout and jit after rollback and uses three round trips',
    async () => {
      const pool = createDatabasePool(databaseUrl, 1);
      const statements: string[] = [];
      const originalConnect = pool.connect.bind(pool);
      pool.connect = ((callback?: unknown) => {
        if (typeof callback === 'function') {
          return (originalConnect as (cb: unknown) => void)(callback);
        }
        return originalConnect().then((client) => {
          const originalQuery = client.query.bind(client);
          const originalRelease = client.release.bind(client);
          client.query = ((...args: unknown[]) => {
            const first = args[0];
            statements.push(
              typeof first === 'string' ? first : ((first as { text?: string })?.text ?? ''),
            );
            return (originalQuery as (...inner: unknown[]) => unknown)(...args);
          }) as typeof client.query;
          client.release = ((...args: unknown[]) => {
            client.query = originalQuery;
            client.release = originalRelease;
            return originalRelease(...(args as [boolean | Error | undefined]));
          }) as typeof client.release;
          return client;
        });
      }) as typeof pool.connect;
      try {
        const before = await pool.query<{ timeout: string; jit: string }>(
          `SELECT current_setting('statement_timeout') AS timeout, current_setting('jit') AS jit`,
        );
        const during = await queryLong<{ timeout: string; jit: string }>(
          pool,
          `SELECT current_setting('statement_timeout') AS timeout, current_setting('jit') AS jit`,
          [],
        );
        expect(during.rows[0]).toEqual({ timeout: '2min', jit: 'off' });
        expect(statements).toEqual([
          `BEGIN; SET LOCAL statement_timeout = ${String(DB_LONG_STATEMENT_TIMEOUT_MS)}; SET LOCAL jit = off`,
          `SELECT current_setting('statement_timeout') AS timeout, current_setting('jit') AS jit`,
          'COMMIT',
        ]);

        statements.length = 0;
        await expect(queryLong(pool, 'SELECT 1 / 0', [])).rejects.toThrow();
        expect(statements).toEqual([
          `BEGIN; SET LOCAL statement_timeout = ${String(DB_LONG_STATEMENT_TIMEOUT_MS)}; SET LOCAL jit = off`,
          'SELECT 1 / 0',
          'ROLLBACK',
        ]);

        const after = await pool.query<{ timeout: string; jit: string }>(
          `SELECT current_setting('statement_timeout') AS timeout, current_setting('jit') AS jit`,
        );
        expect(after.rows[0]).toEqual(before.rows[0]);
        expect(after.rows[0]?.timeout).toBe('5s');
      } finally {
        await pool.end();
      }
    },
  );
});

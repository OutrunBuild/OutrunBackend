// Runtime assembly contract: the governor port must use the Graph entity
// primary key ("{chainId}-{verseId}") rather than an unindexed verseId filter,
// and the lane options must come from the checked-in config/chains.json (the
// same deployment manifest the rest of the service validates).
import { createServer, type Server } from 'node:http';

import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { isAddress } from 'viem';

import {
  createGraphGovernorReader,
  laneChainOptions,
  readChainEntries,
} from '../src/runtime.ts';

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

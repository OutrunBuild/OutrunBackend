// RPC client contract (README "Public RPC defaults"): every chain client is a
// viem `fallback` over the chain's FULL ordered `rpc.public` list in strict
// order — the first entry is always tried first, later entries serve only
// after an earlier one has failed, and no endpoint is probed for latency —
// and the error surfaces once every entry has failed. Real node:http
// JSON-RPC endpoints on 127.0.0.1 stand in for the providers; no outbound
// network.
import { createServer, type Server } from 'node:http';
import { afterAll, describe, expect, it } from 'vitest';

import { createOutrunClient } from '../src/rpc.ts';
import { laneChainOptions, readChainEntries } from '../src/runtime.ts';

const CHAIN = 11155111;

type EndpointOptions = {
  /** Block number `eth_blockNumber` answers with; omit to fail instead. */
  block?: bigint;
  /** Fail every request with this HTTP status. */
  status?: number;
};

type Endpoint = {
  url: string;
  /** JSON-RPC methods this endpoint has received, in arrival order. */
  hits: string[];
  close: () => Promise<void>;
};

const openEndpoints: Endpoint[] = [];

/** A JSON-RPC endpoint on an ephemeral port that counts every request it sees. */
async function startEndpoint(options: EndpointOptions): Promise<Endpoint> {
  const hits: string[] = [];
  const server: Server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', (chunk: Buffer) => chunks.push(chunk));
    req.on('end', () => {
      const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as {
        id: number | string;
        method: string;
      };
      hits.push(body.method);
      if (options.status !== undefined) {
        res.statusCode = options.status;
        res.end('unavailable');
        return;
      }
      res.setHeader('content-type', 'application/json');
      res.end(
        JSON.stringify({
          jsonrpc: '2.0',
          id: body.id,
          result: `0x${(options.block ?? 0n).toString(16)}`,
        }),
      );
    });
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  if (address === null || typeof address === 'string') {
    throw new Error('fake rpc port did not return an ephemeral port');
  }
  const endpoint: Endpoint = {
    url: `http://127.0.0.1:${address.port}`,
    hits,
    close: () =>
      new Promise<void>((resolve, reject) => {
        server.closeAllConnections();
        server.close((error) => (error === undefined ? resolve() : reject(error)));
      }),
  };
  openEndpoints.push(endpoint);
  return endpoint;
}

describe('outrun RPC client', () => {
  afterAll(async () => {
    await Promise.all(openEndpoints.map((endpoint) => endpoint.close()));
  });

  it('builds a strict-order fallback over the full endpoint list', () => {
    const urls = ['https://a.example/rpc', 'https://b.example/rpc'];
    const client = createOutrunClient(CHAIN, urls);
    const transport = client.transport as unknown as {
      type: string;
      transports: Array<{ type: string; value: { url: string } }>;
    };
    expect(transport.type).toBe('fallback');
    expect(transport.transports.map((one) => one.value.url)).toEqual(urls);
    expect(client.chain?.rpcUrls.default.http).toEqual(urls);
  });

  it('serves from the first entry and never contacts the rest while it is healthy', async () => {
    const first = await startEndpoint({ block: 1n });
    const second = await startEndpoint({ block: 2n });
    const client = createOutrunClient(CHAIN, [first.url, second.url]);
    // `rank: false` means no latency probe: a ranked transport would have
    // pinged every entry (`net_listening`) by now.
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(await client.getBlockNumber()).toBe(1n);
    expect(first.hits).toEqual(['eth_blockNumber']);
    expect(second.hits).toEqual([]);
  });

  it('fails over to the next entry when an earlier endpoint errors', async () => {
    const first = await startEndpoint({ status: 503 });
    const second = await startEndpoint({ block: 2n });
    const client = createOutrunClient(CHAIN, [first.url, second.url]);
    expect(await client.getBlockNumber()).toBe(2n);
    expect(first.hits).toEqual(['eth_blockNumber']);
    expect(second.hits).toEqual(['eth_blockNumber']);
  });

  it('surfaces the last endpoint error only after every entry has failed', async () => {
    const first = await startEndpoint({ status: 503 });
    const second = await startEndpoint({ status: 500 });
    const client = createOutrunClient(CHAIN, [first.url, second.url]);
    const error = await client.getBlockNumber().catch((reason: unknown) => reason);
    expect(error).toBeInstanceOf(Error);
    expect((error as { status?: number }).status).toBe(500);
    // Every pass walks the whole list in order; the client's own retry policy
    // decides how many passes happen before the last error surfaces.
    expect(first.hits.length).toBeGreaterThan(0);
    expect(second.hits).toEqual(first.hits);
  });
});

describe('lane chain options', () => {
  it('carries every configured public RPC per chain, in config order', () => {
    const entries = readChainEntries();
    const configured = new Map(entries.map((entry) => [entry.chainId, entry.rpc.public]));
    for (const chain of laneChainOptions(entries)) {
      expect(chain.rpcUrls).toEqual(configured.get(chain.chainId));
    }
  });
});

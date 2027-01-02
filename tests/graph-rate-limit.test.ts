import { createServer, type Server } from 'node:http';

import { afterEach, describe, expect, it, vi } from 'vitest';

import { loadConfig } from '../src/config.ts';
import {
  executeRaw,
  graphRateLimitRemainingMs,
  recordGraphRateLimit,
  resetGraphRateLimitState,
} from '../src/ingest/graph.ts';
import { probeIndexerReadiness } from '../src/lanes/structure.ts';

type Reply = {
  status: number;
  headers?: Record<string, string>;
  body: unknown;
};

async function startGraph(reply: (requestCount: number) => Reply): Promise<{
  url: string;
  requests: () => number;
  close: () => Promise<void>;
}> {
  let count = 0;
  const server: Server = createServer((req, res) => {
    req.resume();
    req.on('end', () => {
      count += 1;
      const out = reply(count);
      res.statusCode = out.status;
      res.setHeader('content-type', 'application/json');
      for (const [key, value] of Object.entries(out.headers ?? {})) {
        res.setHeader(key, value);
      }
      res.end(JSON.stringify(out.body));
    });
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  if (address === null || typeof address === 'string') {
    throw new Error('fake graph did not return an ephemeral port');
  }
  return {
    url: `http://127.0.0.1:${address.port}/graphql`,
    requests: () => count,
    close: () =>
      new Promise<void>((resolve, reject) =>
        server.close((error) => (error === undefined ? resolve() : reject(error))),
      ),
  };
}

function configFor(url: string) {
  return loadConfig({
    DATABASE_URL: 'postgres://localhost:5432/unused',
    RECOMPUTE_TOKEN: 'rate-limit-token',
    SUBGRAPH_URL_421614: url,
    SUBGRAPH_URL_84532: url,
    SUBGRAPH_URL_11155111: url,
  });
}

afterEach(() => {
  resetGraphRateLimitState();
  vi.restoreAllMocks();
});

describe('subgraph 429 cooldown', () => {
  it('honors Retry-After and fails fast until the cooldown expires', async () => {
    let now = 1_800_000_000_000;
    vi.spyOn(Date, 'now').mockImplementation(() => now);
    const graph = await startGraph((count) =>
      count === 1
        ? {
            status: 429,
            headers: { 'retry-after': '120' },
            body: { errors: [{ message: 'rate limited' }] },
          }
        : { status: 200, body: { data: { ok: true } } },
    );
    try {
      const config = configFor(graph.url);
      await expect(executeRaw(config, 84532, 'query X { x }', {})).rejects.toThrow(
        /rate limited; retry in 120s/,
      );
      expect(graph.requests()).toBe(1);

      // The cooldown rejects locally: no request reaches the endpoint.
      await expect(executeRaw(config, 84532, 'query X { x }', {})).rejects.toThrow(
        /rate limited; retry in/,
      );
      expect(graph.requests()).toBe(1);

      now += 121_000;
      await expect(executeRaw(config, 84532, 'query X { x }', {})).resolves.toEqual({ ok: true });
      expect(graph.requests()).toBe(2);
    } finally {
      await graph.close();
    }
  });

  it('uses the later of Retry-After and x-ratelimit-reset', async () => {
    const now = 1_800_000_000_000;
    vi.spyOn(Date, 'now').mockImplementation(() => now);
    const graph = await startGraph(() => ({
      status: 429,
      headers: {
        'retry-after': '5',
        'x-ratelimit-reset': String(Math.floor(now / 1000) + 300),
      },
      body: {},
    }));
    try {
      const config = configFor(graph.url);
      await expect(executeRaw(config, 84532, 'query X { x }', {})).rejects.toThrow(/rate limited/);
      const remaining = graphRateLimitRemainingMs(graph.url, now);
      expect(remaining).toBeGreaterThanOrEqual(300_000);
      expect(remaining).toBeLessThanOrEqual(301_000);
    } finally {
      await graph.close();
    }
  });

  it('falls back to one minute when a 429 carries no usable headers', () => {
    const now = 1_800_000_000_000;
    const cooldown = recordGraphRateLimit('http://example.invalid/graphql', new Headers(), now);
    expect(cooldown).toBe(60_000);
    expect(graphRateLimitRemainingMs('http://example.invalid/graphql', now)).toBe(60_000);
  });

  it('shares the cooldown with the readiness probe', async () => {
    let now = 1_800_000_000_000;
    vi.spyOn(Date, 'now').mockImplementation(() => now);
    const graph = await startGraph(() => ({
      status: 429,
      headers: { 'retry-after': '30' },
      body: {},
    }));
    try {
      const config = configFor(graph.url);
      await expect(executeRaw(config, 84532, 'query X { x }', {})).rejects.toThrow(/rate limited/);
      expect(graph.requests()).toBe(1);

      const reason = await probeIndexerReadiness(graph.url, 1_000);
      expect(reason).toMatch(/probe skipped: endpoint rate limited for 30s/);
      expect(graph.requests()).toBe(1);

      now += 31_000;
      const probe = await probeIndexerReadiness(graph.url, 1_000);
      expect(probe).toMatch(/HTTP 429/);
      expect(graph.requests()).toBe(2);
    } finally {
      await graph.close();
    }
  });
});

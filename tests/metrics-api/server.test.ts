import { connect } from 'node:net';
import { pino } from 'pino';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { METRICS_API_BASE_PATH } from '../../src/metrics/api/contract.ts';
import { MetricsApiError } from '../../src/metrics/api/errors.ts';
import type { QueryBudget, RankedQueryService } from '../../src/metrics/api/query.ts';
import type { QueryExecutor } from '../../src/metrics/api/query-executor.ts';
import { createMetricsApiServer, type MetricsApiServer } from '../../src/metrics/api/server.ts';

const silent = pino({ level: 'silent' });
const TOKEN = 'metrics-token-abcdefghijklmnopqrstuvwxyz';
const BASE = METRICS_API_BASE_PATH;

function fakeDb(fail = false): QueryExecutor {
  return {
    async query() {
      if (fail) throw new Error('db down');
      return { rows: [{ '?column?': 1 }] };
    },
  };
}

function fakeService(overrides: Partial<RankedQueryService> = {}): RankedQueryService {
  return {
    async ranked() {
      return {
        kind: 'rows',
        sortApplied: 'progress',
        fallbackToDefault: false,
        rankedAssets: null,
        rows: [{ verse_id: '1', sort_text: '5.000000' }],
        prices: { UUSD: '1.00000000', UETH: '2.00000000', UBNB: null },
      };
    },
    async totals() {
      return { deployedVerseCount: 12 };
    },
    clearCaches() {},
    ...overrides,
  };
}

const servers: MetricsApiServer[] = [];

async function start(
  options: { db?: QueryExecutor; service?: RankedQueryService; maxInFlight?: number } = {},
): Promise<string> {
  const server = createMetricsApiServer({
    apiToken: TOKEN,
    maxInFlight: options.maxInFlight ?? 12,
    requestTimeoutMs: 8_000,
    chainIds: new Set([421614]),
    db: options.db ?? fakeDb(),
    queryService: options.service ?? fakeService(),
    now: () => Date.now(),
    logger: silent,
  });
  const port = await server.start(0, '127.0.0.1');
  servers.push(server);
  return `http://127.0.0.1:${port}`;
}

function headers(token: string | null = TOKEN, json = true): Record<string, string> {
  const out: Record<string, string> = {};
  if (token !== null) out.authorization = `Bearer ${token}`;
  if (json) out['content-type'] = 'application/json';
  return out;
}

function rankedBody(overrides: Record<string, unknown> = {}): string {
  return JSON.stringify({
    schemaVersion: 1,
    chainId: 421614,
    stage: 'genesis',
    mode: 'all',
    sort: 'progress',
    order: 'desc',
    limit: 24,
    overfetch: 8,
    ...overrides,
  });
}

function rawRequest(port: number, request: string): Promise<string> {
  return new Promise((resolve, reject) => {
    const socket = connect(port, '127.0.0.1', () => {
      socket.write(request);
    });
    socket.setEncoding('utf8');
    let response = '';
    socket.on('data', (chunk: string) => {
      response += chunk;
    });
    socket.on('end', () => resolve(response));
    socket.on('error', reject);
  });
}

describe('metrics api server', () => {
  afterEach(async () => {
    while (servers.length > 0) {
      const server = servers.pop();
      if (server !== undefined) await server.close().catch(() => {});
    }
  });

  it('rejects missing and wrong bearer tokens', async () => {
    const base = await start();
    for (const token of [null, 'wrong']) {
      const response = await fetch(`${base}${BASE}/health`, { headers: headers(token, false) });
      expect(response.status).toBe(401);
      const body = (await response.json()) as { error: { code: string } };
      expect(body.error.code).toBe('UNAUTHORIZED');
    }
  });

  it('serves authenticated health, ranked, and totals responses without CORS headers', async () => {
    const base = await start();
    const health = await fetch(`${base}${BASE}/health`, {
      headers: { ...headers(), 'x-request-id': 'req-health' },
    });
    expect(health.status).toBe(200);
    expect(health.headers.get('x-request-id')).toBe('req-health');
    expect(health.headers.get('access-control-allow-origin')).toBeNull();
    expect(await health.json()).toEqual({ schemaVersion: 1, ok: true });

    const ranked = await fetch(`${base}${BASE}/ranked`, {
      method: 'POST',
      headers: headers(),
      body: rankedBody(),
    });
    expect(ranked.status).toBe(200);
    const rankedJson = (await ranked.json()) as Record<string, unknown>;
    expect(rankedJson).toMatchObject({
      schemaVersion: 1,
      outcome: 'rows',
      sortApplied: 'progress',
      fallbackToDefault: false,
      rankedAssets: null,
      prices: { UUSD: '1.00000000', UETH: '2.00000000', UBNB: null },
    });
    expect(typeof rankedJson.requestId).toBe('string');

    const totals = await fetch(`${base}${BASE}/totals`, {
      headers: { authorization: `Bearer ${TOKEN}` },
    });
    expect(totals.status).toBe(200);
    expect(await totals.json()).toMatchObject({ deployedVerseCount: 12 });
  });

  it('accepts a previous token during rotation', async () => {
    const server = createMetricsApiServer({
      apiToken: TOKEN,
      apiTokenPrevious: 'previous-token-abcdefghijklmnopqrstuvwxyz',
      maxInFlight: 12,
      requestTimeoutMs: 8_000,
      chainIds: new Set([421614]),
      db: fakeDb(),
      queryService: fakeService(),
      now: () => Date.now(),
      logger: silent,
    });
    const port = await server.start(0, '127.0.0.1');
    servers.push(server);
    const response = await fetch(`http://127.0.0.1:${port}${BASE}/health`, {
      headers: headers('previous-token-abcdefghijklmnopqrstuvwxyz', false),
    });
    expect(response.status).toBe(200);
  });

  it('rejects a malformed request target without crashing the server', async () => {
    const base = await start();
    const port = Number(new URL(base).port);
    const response = await rawRequest(
      port,
      `GET http://[ HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer ${TOKEN}\r\nConnection: close\r\n\r\n`,
    );
    expect(response).toMatch(/^HTTP\/1\.1 400 /);
    const body = response.slice(response.indexOf('\r\n\r\n') + 4);
    expect(JSON.parse(body)).toMatchObject({ error: { code: 'INVALID_REQUEST' } });
    const health = await fetch(`${base}${BASE}/health`, {
      headers: { authorization: `Bearer ${TOKEN}` },
    });
    expect(health.status).toBe(200);
  });

  it('marks the request aborted when the client disconnects after sending the body', async () => {
    let started!: () => void;
    const rankedStarted = new Promise<void>((resolve) => {
      started = resolve;
    });
    let release!: () => void;
    const hold = new Promise<void>((resolve) => {
      release = resolve;
    });
    let budgetRef: QueryBudget | null = null;
    const base = await start({
      service: fakeService({
        async ranked(_params, budget) {
          budgetRef = budget;
          started();
          await hold;
          return {
            kind: 'rows',
            sortApplied: 'progress',
            fallbackToDefault: false,
            rankedAssets: null,
            rows: [],
            prices: { UUSD: '1.00000000', UETH: null, UBNB: null },
          };
        },
      }),
    });
    const port = Number(new URL(base).port);
    const body = rankedBody();
    const socket = connect(port, '127.0.0.1', () => {
      socket.write(
        `POST ${BASE}/ranked HTTP/1.1\r\nHost: 127.0.0.1\r\n` +
          `Authorization: Bearer ${TOKEN}\r\nContent-Type: application/json\r\n` +
          `Content-Length: ${Buffer.byteLength(body)}\r\n\r\n${body}`,
      );
    });
    socket.on('error', () => {});
    await rankedStarted;
    socket.destroy();
    try {
      await vi.waitFor(() => {
        expect(budgetRef?.isAborted()).toBe(true);
      });
    } finally {
      release();
    }
  });

  it('reports health database failures as 503 UNAVAILABLE', async () => {
    const base = await start({ db: fakeDb(true) });
    const response = await fetch(`${base}${BASE}/health`, { headers: headers(null, false) });
    expect(response.status).toBe(401);
    const authed = await fetch(`${base}${BASE}/health`, {
      headers: { ...headers(), authorization: `Bearer ${TOKEN}` },
    });
    expect(authed.status).toBe(503);
    expect(await authed.json()).toMatchObject({ error: { code: 'UNAVAILABLE' } });
  });

  it('validates routes, methods, content type, body size, schema, chain id, and position', async () => {
    const base = await start();
    const cases: Array<{ response: Response; status: number; code: string }> = [];
    cases.push({
      response: await fetch(`${base}${BASE}/nope`, { headers: headers() }),
      status: 404,
      code: 'NOT_FOUND',
    });
    cases.push({
      response: await fetch(`${base}${BASE}/ranked`, { headers: headers() }),
      status: 405,
      code: 'METHOD_NOT_ALLOWED',
    });
    cases.push({
      response: await fetch(`${base}${BASE}/ranked`, {
        method: 'POST',
        headers: { authorization: `Bearer ${TOKEN}`, 'content-type': 'text/plain' },
        body: rankedBody(),
      }),
      status: 415,
      code: 'UNSUPPORTED_MEDIA_TYPE',
    });
    cases.push({
      response: await fetch(`${base}${BASE}/ranked`, {
        method: 'POST',
        headers: headers(),
        body: '{bad json',
      }),
      status: 400,
      code: 'INVALID_REQUEST',
    });
    cases.push({
      response: await fetch(`${base}${BASE}/ranked`, {
        method: 'POST',
        headers: headers(),
        body: rankedBody({ chainId: 1 }),
      }),
      status: 400,
      code: 'INVALID_REQUEST',
    });
    cases.push({
      response: await fetch(`${base}${BASE}/ranked`, {
        method: 'POST',
        headers: headers(),
        body: rankedBody({ position: { seg: { '*': null } } }),
      }),
      status: 400,
      code: 'INVALID_REQUEST',
    });
    cases.push({
      response: await fetch(`${base}${BASE}/ranked`, {
        method: 'POST',
        headers: headers(),
        body: rankedBody({ extra: true }),
      }),
      status: 400,
      code: 'INVALID_REQUEST',
    });
    cases.push({
      response: await fetch(`${base}${BASE}/ranked`, {
        method: 'POST',
        headers: headers(),
        body: JSON.stringify({ ...JSON.parse(rankedBody()), pad: 'x'.repeat(17_000) }),
      }),
      status: 413,
      code: 'PAYLOAD_TOO_LARGE',
    });
    for (const testCase of cases) {
      expect(testCase.response.status).toBe(testCase.status);
      expect(await testCase.response.json()).toMatchObject({
        error: { code: testCase.code },
      });
    }
  });

  it('returns the unpriced fallback body and maps service errors', async () => {
    const fallback = await start({
      service: fakeService({
        async ranked() {
          return { kind: 'fallback', reason: 'unpriced-asset' };
        },
      }),
    });
    const fallbackResponse = await fetch(`${fallback}${BASE}/ranked`, {
      method: 'POST',
      headers: headers(),
      body: rankedBody(),
    });
    expect(fallbackResponse.status).toBe(200);
    expect(await fallbackResponse.json()).toMatchObject({
      outcome: 'fallback',
      reason: 'unpriced-asset',
    });

    const errorServer = await start({
      service: fakeService({
        async ranked() {
          throw new MetricsApiError('NOT_READY', 'not ready');
        },
      }),
    });
    const errorResponse = await fetch(`${errorServer}${BASE}/ranked`, {
      method: 'POST',
      headers: headers(),
      body: rankedBody(),
    });
    expect(errorResponse.status).toBe(503);
    expect(await errorResponse.json()).toMatchObject({ error: { code: 'NOT_READY' } });
  });

  it('bounds in-flight requests and does not count health against the limit', async () => {
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    let started!: () => void;
    const ready = new Promise<void>((resolve) => {
      started = resolve;
    });
    const base = await start({
      maxInFlight: 1,
      service: fakeService({
        async ranked() {
          started();
          await gate;
          return {
            kind: 'rows',
            sortApplied: 'progress',
            fallbackToDefault: false,
            rankedAssets: null,
            rows: [],
            prices: { UUSD: '1.00000000', UETH: null, UBNB: null },
          };
        },
      }),
    });
    const first = fetch(`${base}${BASE}/ranked`, {
      method: 'POST',
      headers: headers(),
      body: rankedBody(),
    });
    await ready;
    const second = await fetch(`${base}${BASE}/totals`, {
      headers: { authorization: `Bearer ${TOKEN}` },
    });
    expect(second.status).toBe(503);
    expect(await second.json()).toMatchObject({ error: { code: 'BUSY' } });
    const health = await fetch(`${base}${BASE}/health`, {
      headers: { authorization: `Bearer ${TOKEN}` },
    });
    expect(health.status).toBe(200);
    release();
    expect((await first).status).toBe(200);
  });
});

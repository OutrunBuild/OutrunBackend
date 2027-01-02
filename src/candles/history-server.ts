import { timingSafeEqual } from 'node:crypto';
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { isIP } from 'node:net';

import type { Pool } from 'pg';
import type { Logger } from 'pino';

import { MemoryRateLimitStore, type RateLimitStore } from '../http/rate-limit.ts';
import { errorMessageOf } from '../redact.ts';

import type { CandleApiConfig } from './config.ts';
import {
  alignBeforeToStep,
  isCandleTf,
  normalizeCandleLimit,
  queryCandleHistory,
  type CandleHistoryDeps,
  type CandleTailProvider,
} from './history.ts';
import type { CandleTf } from './types.ts';

export const CANDLE_API_PATH = '/v1/candles/history';

const ALLOWED_PARAMS = new Set([
  'chainId',
  'verseId',
  'tf',
  'before',
  'limit',
  'includeProvisional',
]);
const UINT256_MAX = (1n << 256n) - 1n;
const DECIMAL_RE = /^(0|[1-9][0-9]*)$/;

export type CandleHistoryServer = {
  start(port?: number, host?: string): Promise<number>;
  close(): Promise<void>;
  forceClose(): void;
  address(): { address: string; port: number } | null;
};

export type CandleHistoryServerDeps = {
  pool: Pool;
  config: CandleApiConfig;
  allowedChainIds: readonly number[];
  /** True while the worker holds the chain lease and finalized history is readable. */
  isChainActive?: (chainId: number) => boolean;
  /** True while the live tail engine is present and can serve provisional rows. */
  canServeProvisional?: (chainId: number) => boolean;
  tailProvider?: CandleTailProvider;
  logger?: Logger;
  rateLimitStore?: RateLimitStore;
  nowMs?: () => number;
};

export class CandleApiError extends Error {
  readonly status: number;
  readonly code: string;
  readonly retryAfterSeconds: number | null;

  constructor(status: number, code: string, message: string, retryAfterSeconds?: number) {
    super(message);
    this.name = 'CandleApiError';
    this.status = status;
    this.code = code;
    this.retryAfterSeconds =
      retryAfterSeconds !== undefined && Number.isFinite(retryAfterSeconds)
        ? Math.max(1, Math.ceil(retryAfterSeconds))
        : null;
  }
}

function tokenMatches(header: string | string[] | undefined, expected: string): boolean {
  if (expected.length === 0) return false;
  if (typeof header !== 'string') return false;
  const prefix = 'Bearer ';
  if (!header.startsWith(prefix)) return false;
  const candidate = Buffer.from(header.slice(prefix.length), 'utf8');
  const target = Buffer.from(expected, 'utf8');
  return candidate.length === target.length && timingSafeEqual(candidate, target);
}

function sendJson(
  res: ServerResponse,
  status: number,
  payload: unknown,
  headers: Record<string, string> = {},
): void {
  const body = JSON.stringify(payload);
  res.statusCode = status;
  res.setHeader('content-type', 'application/json; charset=utf-8');
  res.setHeader('content-length', Buffer.byteLength(body));
  res.setHeader('x-content-type-options', 'nosniff');
  if (!res.hasHeader('cache-control')) res.setHeader('cache-control', 'no-store');
  for (const [name, value] of Object.entries(headers)) res.setHeader(name, value);
  res.end(body);
}

function sendApiError(res: ServerResponse, error: CandleApiError): void {
  const headers: Record<string, string> = { 'cache-control': 'no-store' };
  if (error.retryAfterSeconds !== null) {
    headers['retry-after'] = String(error.retryAfterSeconds);
  }
  sendJson(res, error.status, { error: { code: error.code, message: error.message } }, headers);
}

function normalizeClientIp(raw: string | undefined): string | null {
  if (raw === undefined) return null;
  let value = raw.trim();
  if (value.startsWith('[') && value.endsWith(']')) value = value.slice(1, -1);
  if (value.startsWith('::ffff:')) value = value.slice(7);
  if (value.length === 0 || value.length > 64 || isIP(value) === 0) return null;
  return value.toLowerCase();
}

function clientIp(req: IncomingMessage, trustProxy: boolean): string {
  if (trustProxy) {
    const forwarded = req.headers['x-forwarded-for'];
    const raw = Array.isArray(forwarded) ? forwarded[0] : forwarded;
    const first = raw?.split(',')[0];
    const forwardedIp = normalizeClientIp(first);
    if (forwardedIp !== null) return forwardedIp;
  }
  return normalizeClientIp(req.socket.remoteAddress) ?? 'unknown';
}

function parseSingleParam(url: URL, name: string): string | null {
  const values = url.searchParams.getAll(name);
  if (values.length === 0) return null;
  if (values.length > 1) {
    throw new CandleApiError(400, 'INVALID_REQUEST', `duplicate query parameter: ${name}`);
  }
  return values[0] ?? null;
}

function parseHistoryParams(
  url: URL,
  allowedChainIds: ReadonlySet<number>,
): {
  chainId: number;
  verseId: bigint;
  tf: CandleTf;
  before?: number;
  limit?: number;
  includeProvisional: boolean;
} {
  for (const key of url.searchParams.keys()) {
    if (!ALLOWED_PARAMS.has(key)) {
      throw new CandleApiError(400, 'INVALID_REQUEST', `unknown query parameter: ${key}`);
    }
  }
  const rawChainId = parseSingleParam(url, 'chainId');
  if (rawChainId === null || !/^[1-9][0-9]*$/.test(rawChainId)) {
    throw new CandleApiError(400, 'INVALID_REQUEST', 'invalid chainId');
  }
  const chainId = Number(rawChainId);
  if (!Number.isSafeInteger(chainId) || !allowedChainIds.has(chainId)) {
    throw new CandleApiError(400, 'INVALID_REQUEST', 'unsupported chainId');
  }

  const rawVerseId = parseSingleParam(url, 'verseId');
  if (rawVerseId === null || !DECIMAL_RE.test(rawVerseId) || rawVerseId.length > 78) {
    throw new CandleApiError(400, 'INVALID_REQUEST', 'invalid verseId');
  }
  const verseId = BigInt(rawVerseId);
  if (verseId > UINT256_MAX) {
    throw new CandleApiError(400, 'INVALID_REQUEST', 'invalid verseId');
  }

  const rawTf = parseSingleParam(url, 'tf') ?? '1h';
  if (!isCandleTf(rawTf)) {
    throw new CandleApiError(400, 'INVALID_REQUEST', 'invalid tf');
  }
  const tf: CandleTf = rawTf;

  const rawBefore = parseSingleParam(url, 'before');
  let before: number | undefined;
  if (rawBefore !== null) {
    if (!/^[0-9]+$/.test(rawBefore)) {
      throw new CandleApiError(400, 'INVALID_REQUEST', 'invalid before');
    }
    const parsed = Number(rawBefore);
    if (!Number.isSafeInteger(parsed) || parsed <= 0) {
      throw new CandleApiError(400, 'INVALID_REQUEST', 'invalid before');
    }
    before = alignBeforeToStep(parsed, tf);
  }

  const rawLimit = parseSingleParam(url, 'limit');
  let limit: number | undefined;
  if (rawLimit !== null) {
    if (!/^[0-9]+$/.test(rawLimit)) {
      throw new CandleApiError(400, 'INVALID_REQUEST', 'invalid limit');
    }
    const parsed = Number(rawLimit);
    if (!Number.isSafeInteger(parsed) || parsed <= 0) {
      throw new CandleApiError(400, 'INVALID_REQUEST', 'invalid limit');
    }
    limit = normalizeCandleLimit(parsed);
  }

  const rawProvisional = parseSingleParam(url, 'includeProvisional');
  if (rawProvisional !== null && rawProvisional !== '0' && rawProvisional !== '1') {
    throw new CandleApiError(400, 'INVALID_REQUEST', 'includeProvisional must be 0 or 1');
  }
  return {
    chainId,
    verseId,
    tf,
    ...(before === undefined ? {} : { before }),
    ...(limit === undefined ? {} : { limit }),
    includeProvisional: rawProvisional === '1',
  };
}

export function createCandleHistoryServer(deps: CandleHistoryServerDeps): CandleHistoryServer {
  const { pool, config } = deps;
  if (config.token.length === 0) {
    throw new CandleApiError(500, 'CONFIG', 'CANDLE_API_TOKEN is required');
  }
  const allowed = new Set(deps.allowedChainIds);
  const limiter: RateLimitStore =
    deps.rateLimitStore ?? new MemoryRateLimitStore(config.rateLimit.windowMs, deps.nowMs);
  const inFlight = new Set<Promise<void>>();
  const historyDeps: CandleHistoryDeps = {
    pool,
    ...(deps.tailProvider === undefined ? {} : { tailProvider: deps.tailProvider }),
  };
  let server: Server | null = null;
  let boundAddress: { address: string; port: number } | null = null;

  const withTimeout = async <T>(work: Promise<T>, timeoutMs: number): Promise<T> => {
    let timer: NodeJS.Timeout | undefined;
    try {
      return await Promise.race([
        work,
        new Promise<never>((_resolve, reject) => {
          timer = setTimeout(
            () => reject(new CandleApiError(504, 'TIMEOUT', 'history query timed out')),
            timeoutMs,
          );
        }),
      ]);
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  };

  const handle = async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
    const started = Date.now();
    void started;
    if (!tokenMatches(req.headers.authorization, config.token)) {
      sendApiError(res, new CandleApiError(401, 'UNAUTHORIZED', 'missing or invalid bearer token'));
      return;
    }
    if (inFlight.size >= config.maxInFlight) {
      sendJson(
        res,
        503,
        { error: { code: 'BUSY', message: 'server busy, retry shortly' } },
        { 'cache-control': 'no-store', 'retry-after': '1' },
      );
      return;
    }
    const task = (async () => {
      const ip = clientIp(req, config.trustProxy);
      try {
        const decision = await limiter.consumeMany([
          {
            key: 'candle-api:global',
            max: config.rateLimit.globalMax,
            windowMs: config.rateLimit.windowMs,
          },
          {
            key: `candle-api:ip:${ip}`,
            max: config.rateLimit.perIpMax,
            windowMs: config.rateLimit.windowMs,
          },
        ]);
        if (!decision.allowed) {
          throw new CandleApiError(
            429,
            'RATE_LIMITED',
            'too many requests',
            decision.retryAfterSeconds,
          );
        }
        const method = (req.method ?? 'GET').toUpperCase();
        if (method !== 'GET') {
          sendJson(
            res,
            405,
            { error: { code: 'METHOD_NOT_ALLOWED', message: 'GET only' } },
            { 'cache-control': 'no-store', allow: 'GET' },
          );
          return;
        }
        const url = new URL(req.url ?? '/', 'http://127.0.0.1');
        if (url.pathname !== CANDLE_API_PATH) {
          sendApiError(res, new CandleApiError(404, 'NOT_FOUND', 'not found'));
          return;
        }
        const params = parseHistoryParams(url, allowed);
        if (deps.isChainActive !== undefined && !deps.isChainActive(params.chainId)) {
          throw new CandleApiError(503, 'CANDLE_UNAVAILABLE', 'candle stream unavailable');
        }
        if (
          params.includeProvisional &&
          deps.canServeProvisional !== undefined &&
          !deps.canServeProvisional(params.chainId)
        ) {
          throw new CandleApiError(503, 'CANDLE_UNAVAILABLE', 'candle tail unavailable');
        }
        const result = await withTimeout(queryCandleHistory(historyDeps, params), config.timeoutMs);
        const cacheControl = result.cacheable
          ? 'public, s-maxage=60, stale-while-revalidate=120'
          : 'no-store';
        sendJson(res, 200, result, {
          'cache-control': cacheControl,
          vary: 'Authorization',
        });
      } catch (error) {
        if (error instanceof CandleApiError) {
          sendApiError(res, error);
          return;
        }
        deps.logger?.error(
          { error: errorMessageOf(error, [config.token]) },
          'candle history query failed',
        );
        sendApiError(res, new CandleApiError(500, 'INTERNAL', 'history query failed'));
      }
    })();
    inFlight.add(task);
    try {
      await task;
    } finally {
      inFlight.delete(task);
    }
  };

  return {
    start(port = config.port, host = config.host) {
      if (server !== null) throw new Error('candle history server already started');
      const instance = createServer((req, res) => {
        void handle(req, res).catch((error: unknown) => {
          deps.logger?.error(
            { error: errorMessageOf(error, [config.token]) },
            'candle history request failed',
          );
          if (!res.headersSent) {
            sendApiError(res, new CandleApiError(500, 'INTERNAL', 'history query failed'));
          } else {
            res.destroy();
          }
        });
      });
      instance.requestTimeout = config.timeoutMs + 1_000;
      instance.headersTimeout = config.timeoutMs + 2_000;
      return new Promise<number>((resolve, reject) => {
        const onError = (error: Error): void => {
          instance.removeListener('listening', onListening);
          reject(error);
        };
        const onListening = (): void => {
          instance.removeListener('error', onError);
          const addr = instance.address();
          if (addr === null || typeof addr === 'string') {
            reject(new Error('candle history server has no TCP address'));
            return;
          }
          server = instance;
          boundAddress = { address: addr.address, port: addr.port };
          resolve(addr.port);
        };
        instance.once('error', onError);
        instance.once('listening', onListening);
        instance.listen(port, host);
      });
    },
    async close() {
      const instance = server;
      server = null;
      boundAddress = null;
      if (instance === null) return;
      await new Promise<void>((resolve) => {
        instance.close(() => resolve());
        instance.closeAllConnections?.();
      });
    },
    forceClose() {
      const instance = server;
      server = null;
      boundAddress = null;
      if (instance === null) return;
      instance.closeAllConnections?.();
      instance.close();
    },
    address: () => boundAddress,
  };
}

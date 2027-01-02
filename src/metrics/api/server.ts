// HTTP server for the read-only Metrics API. Bearer auth is checked before
// routing; ordinary requests share a bounded in-flight counter while health
// checks stay outside it. No CORS headers are emitted: the only caller is the
// Dapp server through Cloudflare Tunnel + Access.
import { timingSafeEqual } from 'node:crypto';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';

import type { Logger } from 'pino';

import { normalizeRequestId } from '../../claim/request-context.ts';
import { logger as defaultLogger } from '../../logger.ts';
import { errorMessageOf } from '../../redact.ts';
import {
  METRICS_API_BASE_PATH,
  METRICS_API_SCHEMA_VERSION,
  rankedRequestSchema,
  validateRankedPosition,
} from './contract.ts';
import { MetricsApiError } from './errors.ts';
import type { RankedQueryService } from './query.ts';
import {
  createDeadline,
  QueryAbortedError,
  QueryDataError,
  QueryTimeoutError,
  QueryUnavailableError,
  type QueryExecutor,
} from './query-executor.ts';

export const MAX_BODY_BYTES = 16 * 1024;
const HEALTH_TIMEOUT_MS = 2_000;

export interface MetricsApiServer {
  start(port?: number, host?: string): Promise<number>;
  close(): Promise<void>;
  forceClose(): void;
  address(): { address: string; port: number } | null;
}

export type MetricsApiServerDeps = {
  apiToken: string;
  apiTokenPrevious?: string | undefined;
  maxInFlight: number;
  requestTimeoutMs: number;
  chainIds: ReadonlySet<number>;
  db: QueryExecutor;
  queryService: RankedQueryService;
  logger?: Logger | undefined;
  now?: (() => number) | undefined;
};

function tokenMatches(header: string | string[] | undefined, expected: string): boolean {
  if (typeof header !== 'string') return false;
  const prefix = 'Bearer ';
  if (!header.startsWith(prefix)) return false;
  const candidate = Buffer.from(header.slice(prefix.length), 'utf8');
  const target = Buffer.from(expected, 'utf8');
  return candidate.length === target.length && timingSafeEqual(candidate, target);
}

function sendJson(res: ServerResponse, status: number, payload: unknown, requestId: string): void {
  if (res.headersSent || res.writableEnded) return;
  const body = JSON.stringify(payload);
  res.statusCode = status;
  res.setHeader('content-type', 'application/json; charset=utf-8');
  res.setHeader('content-length', Buffer.byteLength(body));
  res.setHeader('cache-control', 'no-store');
  res.setHeader('x-request-id', requestId);
  res.end(body);
}

function sendError(res: ServerResponse, error: MetricsApiError, requestId: string): void {
  sendJson(
    res,
    error.status,
    { error: { code: error.code, message: error.message }, requestId },
    requestId,
  );
}

function mediaTypeOf(header: string | string[] | undefined): string | null {
  if (typeof header !== 'string') return null;
  const part = header.split(';')[0]?.trim().toLowerCase();
  return part === undefined || part.length === 0 ? null : part;
}

class BodyAbortedError extends Error {
  constructor() {
    super('request aborted');
    this.name = 'BodyAbortedError';
  }
}

function readBody(req: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    let settled = false;
    const finish = (fn: () => void): void => {
      if (settled) return;
      settled = true;
      req.removeListener('data', onData);
      req.removeListener('end', onEnd);
      req.removeListener('error', onError);
      req.removeListener('aborted', onAborted);
      req.removeListener('close', onClose);
      fn();
    };
    const onData = (chunk: Buffer): void => {
      if (settled) return;
      size += chunk.length;
      if (size > MAX_BODY_BYTES) {
        req.resume();
        finish(() => reject(new MetricsApiError('PAYLOAD_TOO_LARGE', 'request body too large')));
        return;
      }
      chunks.push(chunk);
    };
    const onEnd = (): void => finish(() => resolve(Buffer.concat(chunks).toString('utf8')));
    const onError = (): void => finish(() => reject(new BodyAbortedError()));
    const onAborted = (): void => finish(() => reject(new BodyAbortedError()));
    const onClose = (): void => {
      if (!req.complete) finish(() => reject(new BodyAbortedError()));
    };
    req.on('data', onData);
    req.on('end', onEnd);
    req.on('error', onError);
    req.on('aborted', onAborted);
    req.on('close', onClose);
  });
}

function mapError(error: unknown, log: Logger, requestId: string): MetricsApiError {
  if (error instanceof MetricsApiError) return error;
  if (error instanceof QueryDataError) {
    return new MetricsApiError('INVALID_REQUEST', 'invalid query input');
  }
  if (error instanceof QueryTimeoutError || error instanceof BodyAbortedError) {
    return new MetricsApiError('TIMEOUT', 'request timed out');
  }
  if (error instanceof QueryAbortedError) return new MetricsApiError('TIMEOUT', 'request aborted');
  if (error instanceof QueryUnavailableError) {
    return new MetricsApiError('UNAVAILABLE', 'database unavailable');
  }
  log.error({ requestId, error: errorMessageOf(error) }, 'metrics api unhandled error');
  return new MetricsApiError('INTERNAL_ERROR', 'internal server error');
}

function routeName(pathname: string): string {
  if (pathname === `${METRICS_API_BASE_PATH}/health`) return 'health';
  if (pathname === `${METRICS_API_BASE_PATH}/ranked`) return 'ranked';
  if (pathname === `${METRICS_API_BASE_PATH}/totals`) return 'totals';
  return 'unknown';
}

function parsePathname(url: string | undefined): string | null {
  try {
    return new URL(url ?? '/', 'http://127.0.0.1').pathname;
  } catch {
    return null;
  }
}

function trackClientAbort(res: ServerResponse): () => boolean {
  let aborted = false;
  res.once('close', () => {
    if (!res.writableEnded) aborted = true;
  });
  return () => aborted;
}

export function createMetricsApiServer(deps: MetricsApiServerDeps): MetricsApiServer {
  const log = deps.logger ?? defaultLogger;
  const now = deps.now ?? Date.now;
  const inFlight = new Set<Promise<void>>();

  function authenticated(req: IncomingMessage): boolean {
    const header = req.headers.authorization;
    if (tokenMatches(header, deps.apiToken)) return true;
    return deps.apiTokenPrevious !== undefined && tokenMatches(header, deps.apiTokenPrevious);
  }

  async function handleHealth(
    res: ServerResponse,
    requestId: string,
    isAborted: () => boolean,
  ): Promise<void> {
    const deadlineAt = now() + Math.min(HEALTH_TIMEOUT_MS, deps.requestTimeoutMs);
    try {
      await deps.db.query('SELECT 1', [], deadlineAt, isAborted);
      sendJson(res, 200, { schemaVersion: METRICS_API_SCHEMA_VERSION, ok: true }, requestId);
    } catch (error) {
      const mapped = mapError(error, log, requestId);
      log.warn({ requestId, error: mapped.message }, 'metrics api health check failed');
      sendError(res, new MetricsApiError('UNAVAILABLE', 'database unavailable'), requestId);
    }
  }

  async function handleRanked(
    req: IncomingMessage,
    res: ServerResponse,
    requestId: string,
    isAborted: () => boolean,
  ): Promise<Record<string, unknown>> {
    if (mediaTypeOf(req.headers['content-type']) !== 'application/json') {
      throw new MetricsApiError('UNSUPPORTED_MEDIA_TYPE', 'content-type must be application/json');
    }
    const raw = await readBody(req);
    let body: unknown;
    try {
      body = JSON.parse(raw);
    } catch {
      throw new MetricsApiError('INVALID_REQUEST', 'request body must be valid JSON');
    }
    const parsed = rankedRequestSchema.safeParse(body);
    if (!parsed.success) {
      throw new MetricsApiError('INVALID_REQUEST', 'invalid ranked request body');
    }
    if (!deps.chainIds.has(parsed.data.chainId)) {
      throw new MetricsApiError('INVALID_REQUEST', 'chainId is not configured');
    }
    const position = validateRankedPosition(parsed.data, parsed.data.position);
    if (!position.ok) throw new MetricsApiError('INVALID_REQUEST', position.message);
    const budget = createDeadline(deps.requestTimeoutMs, now, isAborted);
    const outcome = await deps.queryService.ranked(
      {
        chainId: parsed.data.chainId,
        stage: parsed.data.stage,
        mode: parsed.data.mode,
        sort: parsed.data.sort,
        order: parsed.data.order,
        limit: parsed.data.limit,
        overfetch: parsed.data.overfetch,
        position: position.position,
      },
      { deadlineAt: budget.deadlineAt, isAborted: () => isAborted() || budget.isAborted() },
    );
    if (outcome.kind === 'fallback') {
      return {
        status: 200,
        outcome: 'fallback',
        payload: {
          schemaVersion: METRICS_API_SCHEMA_VERSION,
          requestId,
          outcome: 'fallback',
          reason: outcome.reason,
        },
      };
    }
    return {
      status: 200,
      outcome: 'rows',
      payload: {
        schemaVersion: METRICS_API_SCHEMA_VERSION,
        requestId,
        outcome: 'rows',
        sortApplied: outcome.sortApplied,
        fallbackToDefault: outcome.fallbackToDefault,
        rankedAssets: outcome.rankedAssets,
        rows: outcome.rows,
        prices: outcome.prices,
      },
    };
  }

  async function handleTotals(
    res: ServerResponse,
    requestId: string,
    isAborted: () => boolean,
  ): Promise<Record<string, unknown>> {
    const budget = createDeadline(deps.requestTimeoutMs, now, isAborted);
    const result = await deps.queryService.totals({
      deadlineAt: budget.deadlineAt,
      isAborted: () => isAborted() || budget.isAborted(),
    });
    return {
      status: 200,
      outcome: 'rows',
      payload: {
        schemaVersion: METRICS_API_SCHEMA_VERSION,
        requestId,
        deployedVerseCount: result.deployedVerseCount,
      },
    };
  }

  async function dispatch(
    req: IncomingMessage,
    res: ServerResponse,
    requestId: string,
    pathname: string,
    method: string,
    isAborted: () => boolean,
  ): Promise<Record<string, unknown>> {
    if (pathname === `${METRICS_API_BASE_PATH}/health`) {
      if (method !== 'GET') {
        throw new MetricsApiError('METHOD_NOT_ALLOWED', 'method not allowed');
      }
      await handleHealth(res, requestId, isAborted);
      return { status: 200, outcome: 'health', payload: undefined };
    }
    if (pathname === `${METRICS_API_BASE_PATH}/ranked`) {
      if (method !== 'POST') {
        throw new MetricsApiError('METHOD_NOT_ALLOWED', 'method not allowed');
      }
      return handleRanked(req, res, requestId, isAborted);
    }
    if (pathname === `${METRICS_API_BASE_PATH}/totals`) {
      if (method !== 'GET') {
        throw new MetricsApiError('METHOD_NOT_ALLOWED', 'method not allowed');
      }
      return handleTotals(res, requestId, isAborted);
    }
    throw new MetricsApiError('NOT_FOUND', 'route not found');
  }

  const server = createServer((req, res) => {
    const startedAt = now();
    const requestId = normalizeRequestId(req.headers['x-request-id']);
    res.setHeader('x-request-id', requestId);
    const method = (req.method ?? 'GET').toUpperCase();
    const pathname = parsePathname(req.url);
    if (pathname === null) {
      const error = new MetricsApiError('INVALID_REQUEST', 'invalid request target');
      sendError(res, error, requestId);
      log.info(
        { requestId, route: 'unknown', status: error.status, latencyMs: now() - startedAt },
        'metrics api request',
      );
      return;
    }
    const route = routeName(pathname);

    if (!authenticated(req)) {
      const error = new MetricsApiError('UNAUTHORIZED', 'missing or invalid bearer token');
      sendError(res, error, requestId);
      log.info(
        { requestId, route, status: error.status, latencyMs: now() - startedAt },
        'metrics api request',
      );
      return;
    }

    if (route === 'health') {
      const isAborted = trackClientAbort(res);
      const task = dispatch(req, res, requestId, pathname, method, isAborted)
        .then(({ payload }) => {
          if (payload !== undefined) sendJson(res, 200, payload, requestId);
        })
        .catch((error: unknown) => {
          const mapped = mapError(error, log, requestId);
          sendError(res, mapped, requestId);
        })
        .finally(() => {
          log.info(
            {
              requestId,
              route,
              status: res.statusCode,
              latencyMs: now() - startedAt,
            },
            'metrics api request',
          );
        });
      void task;
      return;
    }

    if (inFlight.size >= deps.maxInFlight) {
      const error = new MetricsApiError('BUSY', 'server busy, retry shortly');
      sendError(res, error, requestId);
      log.info(
        { requestId, route, status: error.status, latencyMs: now() - startedAt, outcome: 'busy' },
        'metrics api request',
      );
      return;
    }

    const isAborted = trackClientAbort(res);
    let outcome = 'error';
    const task = (async (): Promise<void> => {
      try {
        const result = await dispatch(req, res, requestId, pathname, method, isAborted);
        outcome = String(result.outcome);
        sendJson(res, 200, result.payload, requestId);
      } catch (error) {
        const mapped = mapError(error, log, requestId);
        outcome = mapped.code;
        sendError(res, mapped, requestId);
      } finally {
        log.info(
          {
            requestId,
            route,
            status: res.statusCode,
            latencyMs: now() - startedAt,
            outcome,
          },
          'metrics api request',
        );
      }
    })();
    inFlight.add(task);
    void task.finally(() => {
      inFlight.delete(task);
    });
  });

  server.requestTimeout = deps.requestTimeoutMs + 2_000;
  server.headersTimeout = Math.min(10_000, server.requestTimeout);
  server.keepAliveTimeout = 5_000;

  return {
    start(port = 0, host = '127.0.0.1') {
      return new Promise<number>((resolve, reject) => {
        const onError = (error: Error) => {
          server.removeListener('listening', onListening);
          reject(error);
        };
        const onListening = () => {
          server.removeListener('error', onError);
          const addr = server.address();
          if (addr === null || typeof addr === 'string') {
            reject(new Error('metrics api server bound to unexpected address'));
            return;
          }
          resolve(addr.port);
        };
        server.once('error', onError);
        server.once('listening', onListening);
        server.listen(port, host);
      });
    },
    async close() {
      await new Promise<void>((resolve, reject) => {
        server.close((error) => {
          if (error !== undefined && error !== null) reject(error);
          else resolve();
        });
      });
      await Promise.allSettled([...inFlight]);
    },
    forceClose() {
      server.closeAllConnections();
    },
    address() {
      const addr = server.address();
      if (addr === null || typeof addr === 'string') return null;
      return { address: addr.address, port: addr.port };
    },
  };
}

import { timingSafeEqual } from 'node:crypto';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';

import type { Pool } from 'pg';
import type { Logger } from 'pino';
import { z } from 'zod';

import {
  createUpstashRedisRateLimitStore,
  MemoryRateLimitStore,
  RateLimitBackendError,
  type RateLimitEntry,
  type RateLimitStore,
} from '../claim/rate-limit.ts';
import { normalizeRequestId, runWithRequestId } from '../claim/request-context.ts';
import { errorMessageOf } from '../redact.ts';
import {
  checksumEvmAddress,
  normalizeEvmAddress,
  REFERRAL_CREATE_ACTION,
  validateCreateReferralCodeProof,
} from './auth.ts';
import { normalizeReferralCode } from './code.ts';
import { REFERRAL_API_BASE_PATH, type ReferralConfig } from './config.ts';
import { ReferralError } from './errors.ts';
import {
  createOrGetReferralCode,
  findReferralCodeByAddress,
  findReferralCodeByCode,
  type ReferralCodeRow,
} from './store.ts';

const MAX_BODY_BYTES = 16 * 1024;

export interface ReferralServer {
  start(port?: number, host?: string): Promise<number>;
  close(): Promise<void>;
  forceClose(): void;
  address(): { address: string; port: number } | null;
}

export interface ReferralServerDeps {
  pool: Pool;
  config: ReferralConfig;
  logger?: Logger | undefined;
  rateLimitStore?: RateLimitStore | undefined;
  nowMs?: (() => number) | undefined;
}

interface CachedCodeEntry {
  address: `0x${string}`;
  createdAt: string;
  expiresAt: number;
}

const createCodeBodySchema = z.object({
  account: z.string().min(1),
  appDomain: z.string().min(1),
  chainId: z.number().int().positive(),
  action: z.literal(REFERRAL_CREATE_ACTION).optional(),
  nonce: z.string().min(1),
  deadline: z.number().int().positive(),
  signature: z.string().min(1),
});

function tokenMatches(header: string | string[] | undefined, expected: string): boolean {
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
  extraHeaders: Record<string, string> = {},
): void {
  const body = JSON.stringify(payload);
  res.statusCode = status;
  res.setHeader('content-type', 'application/json; charset=utf-8');
  res.setHeader('content-length', Buffer.byteLength(body));
  res.setHeader('cache-control', 'no-store');
  for (const [name, value] of Object.entries(extraHeaders)) {
    res.setHeader(name, value);
  }
  res.end(body);
}

function sendError(
  res: ServerResponse,
  error: ReferralError,
  requestId: string,
  extraHeaders: Record<string, string> = {},
): void {
  sendJson(
    res,
    error.status,
    {
      error: {
        code: error.code,
        message: error.message,
        ...(Object.keys(error.details).length > 0 ? { details: error.details } : {}),
      },
      requestId,
    },
    extraHeaders,
  );
}

function readBody(req: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    let rejected = false;
    req.on('data', (chunk: Buffer) => {
      if (rejected) return;
      size += chunk.length;
      if (size > MAX_BODY_BYTES) {
        rejected = true;
        reject(new ReferralError('INVALID_REQUEST', 'request body too large', {}, 413));
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      if (!rejected) resolve(Buffer.concat(chunks).toString('utf8'));
    });
    req.on('error', (error) => {
      if (!rejected) reject(error);
    });
  });
}

function resolveClientIp(req: IncomingMessage): string {
  const forwarded = req.headers['x-forwarded-for'];
  const raw = Array.isArray(forwarded) ? forwarded[0] : forwarded;
  if (typeof raw === 'string' && raw.trim().length > 0) {
    const first = raw.split(',')[0]?.trim();
    if (first !== undefined && first.length > 0 && first.length <= 64) return first;
  }
  const remote = req.socket?.remoteAddress?.trim();
  return remote && remote.length <= 64 ? remote : 'unknown';
}

function safeDecodeSegment(raw: string): string {
  try {
    return decodeURIComponent(raw);
  } catch {
    throw new ReferralError('INVALID_REQUEST', 'invalid path parameter encoding');
  }
}

export function createReferralServer(deps: ReferralServerDeps): ReferralServer {
  const { pool, config } = deps;
  const log = deps.logger;
  const nowMs = deps.nowMs ?? (() => Date.now());
  const limiter: RateLimitStore =
    deps.rateLimitStore ??
    (config.rateLimit.redisRestUrl !== undefined && config.rateLimit.redisRestToken !== undefined
      ? createUpstashRedisRateLimitStore({
          restUrl: config.rateLimit.redisRestUrl,
          restToken: config.rateLimit.redisRestToken,
          windowMs: config.rateLimit.windowMs,
          keyPrefix: 'outrun:referral:rl:',
        })
      : new MemoryRateLimitStore(config.rateLimit.windowMs, nowMs));

  // Positive-only LRU cache (code -> address/createdAt). Never caches 404 so a newly created
  // code is immediately resolvable across requests.
  const positiveCache = new Map<string, CachedCodeEntry>();
  const inFlight = new Set<Promise<void>>();

  const readCache = (code: string): CachedCodeEntry | null => {
    if (config.cacheTtlMs <= 0) return null;
    const entry = positiveCache.get(code);
    if (entry === undefined) return null;
    if (entry.expiresAt <= nowMs()) {
      positiveCache.delete(code);
      return null;
    }
    // Refresh insertion order for LRU eviction.
    positiveCache.delete(code);
    positiveCache.set(code, entry);
    return entry;
  };

  const writeCache = (row: ReferralCodeRow): void => {
    if (config.cacheTtlMs <= 0) return;
    if (positiveCache.has(row.code)) {
      positiveCache.delete(row.code);
    } else if (positiveCache.size >= config.cacheMaxEntries) {
      const oldest = positiveCache.keys().next().value as string | undefined;
      if (oldest !== undefined) positiveCache.delete(oldest);
    }
    positiveCache.set(row.code, {
      address: checksumEvmAddress(row.address),
      createdAt: row.createdAt,
      expiresAt: nowMs() + config.cacheTtlMs,
    });
  };

  const enforceWriteRateLimit = async (entries: readonly RateLimitEntry[]): Promise<void> => {
    try {
      const decision = await limiter.consumeMany(entries);
      if (!decision.allowed) {
        throw new ReferralError('RATE_LIMITED', 'too many referral code requests', {
          retryAfter: decision.retryAfterSeconds,
        });
      }
    } catch (error) {
      if (error instanceof ReferralError) throw error;
      if (error instanceof RateLimitBackendError) {
        throw new ReferralError('RATE_LIMIT_UNAVAILABLE', 'rate limit backend unavailable');
      }
      throw error;
    }
  };

  const handleRequest = async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
    const requestId = normalizeRequestId(req.headers['x-request-id']);
    res.setHeader('x-request-id', requestId);

    if (!tokenMatches(req.headers.authorization, config.apiToken)) {
      sendError(
        res,
        new ReferralError('UNAUTHORIZED', 'missing or invalid bearer token'),
        requestId,
      );
      return;
    }

    if (inFlight.size >= config.maxInFlight) {
      sendError(
        res,
        new ReferralError('RATE_LIMITED', 'server busy, retry shortly', { retryAfter: 1 }),
        requestId,
        { 'retry-after': '1' },
      );
      return;
    }

    await runWithRequestId(requestId, async () => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      const method = (req.method ?? 'GET').toUpperCase();
      const pathname = url.pathname;

      if (method === 'GET' && pathname === `${REFERRAL_API_BASE_PATH}/health`) {
        try {
          await pool.query('SELECT 1');
          sendJson(res, 200, { ok: true });
        } catch (error) {
          log?.warn(
            { requestId, error: errorMessageOf(error) },
            'referral api health check failed',
          );
          sendError(
            res,
            new ReferralError('SERVICE_UNAVAILABLE', 'database unavailable'),
            requestId,
          );
        }
        return;
      }

      if (method === 'GET' && pathname.startsWith(`${REFERRAL_API_BASE_PATH}/codes/`)) {
        const rawSegment = pathname.slice(`${REFERRAL_API_BASE_PATH}/codes/`.length);
        if (rawSegment.includes('/')) {
          sendError(res, new ReferralError('NOT_FOUND', 'route not found'), requestId);
          return;
        }
        const code = normalizeReferralCode(safeDecodeSegment(rawSegment));
        if (code === null) {
          sendError(
            res,
            new ReferralError('INVALID_REQUEST', 'invalid referral code format'),
            requestId,
          );
          return;
        }
        const cached = readCache(code);
        if (cached !== null) {
          sendJson(res, 200, {
            code,
            address: cached.address,
            createdAt: cached.createdAt,
          });
          return;
        }
        const row = await findReferralCodeByCode(pool, code);
        if (row === null) {
          sendError(res, new ReferralError('NOT_FOUND', 'referral code not found'), requestId);
          return;
        }
        writeCache(row);
        sendJson(res, 200, {
          code: row.code,
          address: checksumEvmAddress(row.address),
          createdAt: row.createdAt,
        });
        return;
      }

      if (method === 'GET' && pathname.startsWith(`${REFERRAL_API_BASE_PATH}/accounts/`)) {
        const rawSegment = pathname.slice(`${REFERRAL_API_BASE_PATH}/accounts/`.length);
        if (rawSegment.includes('/')) {
          sendError(res, new ReferralError('NOT_FOUND', 'route not found'), requestId);
          return;
        }
        const address = normalizeEvmAddress(safeDecodeSegment(rawSegment));
        if (address === null) {
          sendError(
            res,
            new ReferralError('INVALID_REQUEST', 'invalid EVM account address'),
            requestId,
          );
          return;
        }
        const row = await findReferralCodeByAddress(pool, address);
        if (row !== null) {
          writeCache(row);
        }
        sendJson(res, 200, {
          code: row?.code ?? null,
          address: checksumEvmAddress(address),
          createdAt: row?.createdAt ?? null,
        });
        return;
      }

      if (method === 'POST' && pathname === `${REFERRAL_API_BASE_PATH}/codes`) {
        const clientIp = resolveClientIp(req);
        const rawBody = await readBody(req);
        let parsedJson: unknown;
        try {
          parsedJson = rawBody.trim().length > 0 ? JSON.parse(rawBody) : null;
        } catch {
          throw new ReferralError('INVALID_REQUEST', 'request body is not valid JSON');
        }
        const parsed = createCodeBodySchema.safeParse(parsedJson);
        if (!parsed.success) {
          throw new ReferralError('INVALID_REQUEST', 'invalid referral code creation payload');
        }
        const account = normalizeEvmAddress(parsed.data.account);
        if (account === null) {
          throw new ReferralError('INVALID_REQUEST', 'invalid EVM account address');
        }
        // Charge IP + global buckets before signature verification, and charge the per-account
        // bucket only after proof verification so forged requests cannot starve a victim's bucket.
        await enforceWriteRateLimit([
          { key: `ip:${clientIp}`, max: config.rateLimit.perIpMax },
          { key: 'global:write', max: config.rateLimit.globalMax },
        ]);
        const validation = await validateCreateReferralCodeProof(
          {
            account,
            appDomain: parsed.data.appDomain,
            chainId: parsed.data.chainId,
            nonce: parsed.data.nonce as `0x${string}`,
            deadline: parsed.data.deadline,
            signature: parsed.data.signature as `0x${string}`,
          },
          {
            expectedAppDomain: config.appDomain,
            allowedChainIds: config.allowedChainIds,
            nowSeconds: Math.floor(nowMs() / 1000),
          },
        );
        if (!validation.ok) {
          throw new ReferralError(validation.code, validation.message);
        }
        await enforceWriteRateLimit([
          { key: `account:${account}`, max: config.rateLimit.perAddressMax },
        ]);
        const result = await createOrGetReferralCode(pool, validation.proof);
        writeCache(result.row);
        sendJson(res, result.created ? 201 : 200, {
          code: result.row.code,
          address: checksumEvmAddress(result.row.address),
          createdAt: result.row.createdAt,
          created: result.created,
        });
        return;
      }

      sendError(res, new ReferralError('NOT_FOUND', 'route not found'), requestId);
    });
  };

  const server = createServer((req, res) => {
    const requestId = normalizeRequestId(req.headers['x-request-id']);
    const task = handleRequest(req, res).catch((error: unknown) => {
      if (res.headersSent) return;
      if (error instanceof ReferralError) {
        const retryAfter: Record<string, string> =
          error.code === 'RATE_LIMITED' && typeof error.details.retryAfter === 'number'
            ? { 'retry-after': String(error.details.retryAfter) }
            : {};
        sendError(res, error, requestId, retryAfter);
        return;
      }
      log?.error({ requestId, error: errorMessageOf(error) }, 'referral api unhandled error');
      sendError(res, new ReferralError('INTERNAL_ERROR', 'internal server error'), requestId);
    });
    inFlight.add(task);
    void task.finally(() => {
      inFlight.delete(task);
    });
  });

  server.requestTimeout = 15_000;
  server.headersTimeout = 10_000;
  server.keepAliveTimeout = 5_000;

  return {
    start(port = config.apiPort, host = config.apiHost) {
      return new Promise<number>((resolve, reject) => {
        const onError = (error: Error) => {
          server.removeListener('listening', onListening);
          reject(error);
        };
        const onListening = () => {
          server.removeListener('error', onError);
          const addr = server.address();
          if (addr === null || typeof addr === 'string') {
            reject(new Error('referral server bound to unexpected address'));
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

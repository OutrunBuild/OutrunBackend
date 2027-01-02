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
  NOTIFY_BIND_ACTION,
  NOTIFY_UNBIND_ACTION,
  generateBindToken,
  hashBindToken,
  normalizeEvmAddress,
  validateNotifyProof,
} from './auth.ts';
import { NOTIFY_API_BASE_PATH, type NotifyApiConfig } from './config.ts';
import { NotifyError } from './errors.ts';
import { isAddressBound, issueBindToken, unbindAddressWithProof } from './store.ts';

const MAX_BODY_BYTES = 16 * 1024;

export interface NotifyServer {
  start(port?: number, host?: string): Promise<number>;
  close(): Promise<void>;
  forceClose(): void;
  address(): { address: string; port: number } | null;
}

export interface NotifyServerDeps {
  pool: Pool;
  config: NotifyApiConfig;
  logger?: Logger | undefined;
  rateLimitStore?: RateLimitStore | undefined;
  nowMs?: (() => number) | undefined;
  generateToken?: (() => string) | undefined;
}

const signedProofBodySchema = z.object({
  account: z.string().min(1),
  appDomain: z.string().min(1),
  chainId: z.number().int().positive(),
  action: z.enum([NOTIFY_BIND_ACTION, NOTIFY_UNBIND_ACTION]).optional(),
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
  error: NotifyError,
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
        reject(new NotifyError('INVALID_REQUEST', 'request body too large', {}, 413));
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
    throw new NotifyError('INVALID_REQUEST', 'invalid path parameter encoding');
  }
}

export function createNotifyServer(deps: NotifyServerDeps): NotifyServer {
  const { pool, config } = deps;
  const log = deps.logger;
  const nowMs = deps.nowMs ?? (() => Date.now());
  const nextToken = deps.generateToken ?? (() => generateBindToken());
  const limiter: RateLimitStore =
    deps.rateLimitStore ??
    (config.rateLimit.redisRestUrl !== undefined && config.rateLimit.redisRestToken !== undefined
      ? createUpstashRedisRateLimitStore({
          restUrl: config.rateLimit.redisRestUrl,
          restToken: config.rateLimit.redisRestToken,
          windowMs: config.rateLimit.windowMs,
          keyPrefix: 'outrun:notify:rl:',
        })
      : new MemoryRateLimitStore(config.rateLimit.windowMs, nowMs));

  const inFlight = new Set<Promise<void>>();

  const enforceRateLimit = async (entries: readonly RateLimitEntry[]): Promise<void> => {
    try {
      const decision = await limiter.consumeMany(entries);
      if (!decision.allowed) {
        throw new NotifyError('RATE_LIMITED', 'too many notification requests', {
          retryAfter: decision.retryAfterSeconds,
        });
      }
    } catch (error) {
      if (error instanceof NotifyError) throw error;
      if (error instanceof RateLimitBackendError) {
        throw new NotifyError('RATE_LIMIT_UNAVAILABLE', 'rate limit backend unavailable');
      }
      throw error;
    }
  };

  const handleSignedPost = async (
    req: IncomingMessage,
    expectedAction: typeof NOTIFY_BIND_ACTION | typeof NOTIFY_UNBIND_ACTION,
  ) => {
    const clientIp = resolveClientIp(req);
    const rawBody = await readBody(req);
    let parsedJson: unknown;
    try {
      parsedJson = rawBody.trim().length > 0 ? JSON.parse(rawBody) : null;
    } catch {
      throw new NotifyError('INVALID_REQUEST', 'request body is not valid JSON');
    }
    const parsed = signedProofBodySchema.safeParse(parsedJson);
    if (!parsed.success) {
      throw new NotifyError('INVALID_REQUEST', 'invalid signed payload');
    }
    const account = normalizeEvmAddress(parsed.data.account);
    if (account === null) {
      throw new NotifyError('INVALID_REQUEST', 'invalid EVM account address');
    }
    await enforceRateLimit([
      { key: `ip:${clientIp}`, max: config.rateLimit.perIpMax },
      { key: 'global:write', max: config.rateLimit.globalMax },
    ]);
    const validation = await validateNotifyProof(
      {
        account,
        appDomain: parsed.data.appDomain,
        chainId: parsed.data.chainId,
        action: parsed.data.action ?? expectedAction,
        nonce: parsed.data.nonce as `0x${string}`,
        deadline: parsed.data.deadline,
        signature: parsed.data.signature as `0x${string}`,
      },
      {
        expectedAction,
        expectedAppDomain: config.appDomain,
        allowedChainIds: config.allowedChainIds,
        nowSeconds: Math.floor(nowMs() / 1000),
      },
    );
    if (!validation.ok) {
      throw new NotifyError(validation.code, validation.message);
    }
    await enforceRateLimit([{ key: `addr:${account}`, max: config.rateLimit.perAddressMax }]);
    return validation.proof;
  };

  const handleRequest = async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
    const requestId = normalizeRequestId(req.headers['x-request-id']);
    res.setHeader('x-request-id', requestId);

    if (!tokenMatches(req.headers.authorization, config.apiToken)) {
      sendError(res, new NotifyError('UNAUTHORIZED', 'missing or invalid bearer token'), requestId);
      return;
    }

    if (inFlight.size >= config.maxInFlight) {
      sendError(
        res,
        new NotifyError('RATE_LIMITED', 'server busy, retry shortly', { retryAfter: 1 }),
        requestId,
        { 'retry-after': '1' },
      );
      return;
    }

    await runWithRequestId(requestId, async () => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      const method = (req.method ?? 'GET').toUpperCase();
      const pathname = url.pathname;

      if (method === 'GET' && pathname === `${NOTIFY_API_BASE_PATH}/health`) {
        try {
          await pool.query('SELECT 1');
          sendJson(res, 200, { ok: true });
        } catch (error) {
          log?.warn({ requestId, error: errorMessageOf(error) }, 'notify api health check failed');
          sendError(res, new NotifyError('SERVICE_UNAVAILABLE', 'database unavailable'), requestId);
        }
        return;
      }

      if (method === 'GET' && pathname.startsWith(`${NOTIFY_API_BASE_PATH}/accounts/`)) {
        const rawSegment = pathname.slice(`${NOTIFY_API_BASE_PATH}/accounts/`.length);
        if (rawSegment.includes('/')) {
          sendError(res, new NotifyError('NOT_FOUND', 'route not found'), requestId);
          return;
        }
        const address = normalizeEvmAddress(safeDecodeSegment(rawSegment));
        if (address === null) {
          sendError(
            res,
            new NotifyError('INVALID_REQUEST', 'invalid EVM account address'),
            requestId,
          );
          return;
        }
        const clientIp = resolveClientIp(req);
        await enforceRateLimit([
          { key: `ip-read:${clientIp}`, max: config.rateLimit.perIpMax * 2 },
          { key: 'global:read', max: config.rateLimit.globalMax * 2 },
        ]);
        const bound = await isAddressBound(pool, address);
        // Minimal response: no chat_id, no username, no boundAt timestamp (privacy protection).
        sendJson(res, 200, { bound });
        return;
      }

      if (method === 'POST' && pathname === `${NOTIFY_API_BASE_PATH}/bind-tokens`) {
        const proof = await handleSignedPost(req, NOTIFY_BIND_ACTION);
        const token = nextToken();
        const tokenHash = hashBindToken(token);
        const { expiresAt } = await issueBindToken(pool, {
          proof,
          tokenHash,
          ttlSeconds: config.bindTokenTtlSeconds,
          nowMs: nowMs(),
        });
        const deepLinkUrl = `https://t.me/${config.botUsername}?start=${token}`;
        sendJson(res, 201, { deepLinkUrl, expiresAt });
        return;
      }

      if (method === 'POST' && pathname === `${NOTIFY_API_BASE_PATH}/unbind`) {
        const proof = await handleSignedPost(req, NOTIFY_UNBIND_ACTION);
        await unbindAddressWithProof(pool, proof, nowMs());
        sendJson(res, 200, { ok: true });
        return;
      }

      sendError(res, new NotifyError('NOT_FOUND', 'route not found'), requestId);
    });
  };

  const httpServer = createServer((req, res) => {
    const task = handleRequest(req, res).catch((error: unknown) => {
      const requestId = String(res.getHeader('x-request-id') ?? '');
      if (error instanceof NotifyError) {
        const headers: Record<string, string> = {};
        if (error.code === 'RATE_LIMITED' && typeof error.details.retryAfter === 'number') {
          headers['retry-after'] = String(error.details.retryAfter);
        }
        sendError(res, error, requestId, headers);
        return;
      }
      log?.error({ requestId, error: errorMessageOf(error) }, 'notify api unhandled error');
      if (!res.headersSent) {
        sendError(res, new NotifyError('INTERNAL_ERROR', 'internal server error'), requestId);
      }
    });
    inFlight.add(task);
    void task.finally(() => {
      inFlight.delete(task);
    });
  });

  return {
    start(port = config.apiPort, host = config.apiHost): Promise<number> {
      return new Promise((resolve, reject) => {
        httpServer.once('error', reject);
        httpServer.listen(port, host, () => {
          httpServer.off('error', reject);
          const addr = httpServer.address();
          resolve(typeof addr === 'object' && addr !== null ? addr.port : port);
        });
      });
    },
    close(): Promise<void> {
      return new Promise((resolve, reject) => {
        httpServer.close((error) => {
          if (error !== undefined && error !== null) reject(error);
          else resolve();
        });
      });
    },
    forceClose(): void {
      httpServer.closeAllConnections();
    },
    address(): { address: string; port: number } | null {
      const addr = httpServer.address();
      return typeof addr === 'object' && addr !== null
        ? { address: addr.address, port: addr.port }
        : null;
    },
  };
}

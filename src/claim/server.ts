import { randomUUID, timingSafeEqual } from 'node:crypto';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';

import type { Logger } from 'pino';

import { isValidEvmAddress } from './auth.ts';
import type { ClaimConfig } from './config.ts';
import { ClaimError } from './errors.ts';
import { errorMessageOf } from '../redact.ts';
import type { ClaimService, VerifiedRateLimitSubject } from './service.ts';

const MAX_BODY_BYTES = 64 * 1024;
const BASE_PATH = '/v1/airdrop';

export interface ClaimServerDeps {
  service: ClaimService;
  config: ClaimConfig;
  logger?: Logger | undefined;
}

export interface ClaimServer {
  start(port?: number, host?: string): Promise<number>;
  close(): Promise<void>;
  forceClose(): void;
  waitForIdle(): Promise<void>;
  address(): { address: string; port: number } | null;
  handler(req: IncomingMessage, res: ServerResponse): Promise<void>;
}

export interface RateLimitEntry {
  key: string;
  max: number;
}

export class RateLimiter {
  private readonly buckets = new Map<string, number[]>();
  private readonly windowMs: number;
  private readonly nowMs: () => number;
  private readonly maxBuckets: number;

  constructor(windowMs: number, nowMs: () => number = () => Date.now(), maxBuckets = 10_000) {
    if (!Number.isFinite(windowMs) || windowMs <= 0) {
      throw new Error('rate limiter windowMs must be a positive number');
    }
    this.windowMs = windowMs;
    this.nowMs = nowMs;
    this.maxBuckets = maxBuckets;
  }

  private keyOf(rawKey: string): string {
    return rawKey.length > 200 ? rawKey.slice(0, 200) : rawKey;
  }

  private prune(now: number): void {
    const cutoff = now - this.windowMs;
    for (const [key, stamps] of this.buckets) {
      const last = stamps[stamps.length - 1];
      if (last === undefined || last <= cutoff) this.buckets.delete(key);
    }
    while (this.buckets.size >= this.maxBuckets) {
      const oldestKey = this.buckets.keys().next().value as string | undefined;
      if (oldestKey === undefined) break;
      this.buckets.delete(oldestKey);
    }
  }

  hasCapacity(entries: readonly RateLimitEntry[]): { allowed: boolean; retryAfterSeconds: number } {
    const now = this.nowMs();
    const cutoff = now - this.windowMs;
    const grouped = new Map<string, { max: number; count: number }>();
    for (const entry of entries) {
      const key = this.keyOf(entry.key);
      const current = grouped.get(key);
      if (current === undefined) {
        grouped.set(key, { max: entry.max, count: 1 });
      } else {
        current.count += 1;
        current.max = Math.min(current.max, entry.max);
      }
    }
    for (const [key, { max, count }] of grouped) {
      const existing = (this.buckets.get(key) ?? []).filter((stamp) => stamp > cutoff);
      if (existing.length + count > max) {
        const oldest = existing[0] ?? now;
        const retryAfterSeconds = Math.max(1, Math.ceil((oldest + this.windowMs - now) / 1000));
        return { allowed: false, retryAfterSeconds };
      }
    }
    return { allowed: true, retryAfterSeconds: 0 };
  }

  consumeMany(entries: readonly RateLimitEntry[]): { allowed: boolean; retryAfterSeconds: number } {
    const precheck = this.hasCapacity(entries);
    if (!precheck.allowed) return precheck;
    const now = this.nowMs();
    const cutoff = now - this.windowMs;
    for (const entry of entries) {
      const key = this.keyOf(entry.key);
      if (!this.buckets.has(key) && this.buckets.size >= this.maxBuckets) this.prune(now);
      const existing = (this.buckets.get(key) ?? []).filter((stamp) => stamp > cutoff);
      existing.push(now);
      this.buckets.set(key, existing);
    }
    return { allowed: true, retryAfterSeconds: 0 };
  }

  consume(rawKey: string, max: number): { allowed: boolean; retryAfterSeconds: number } {
    return this.consumeMany([{ key: rawKey, max }]);
  }

  reset(): void {
    this.buckets.clear();
  }
}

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
  for (const [name, value] of Object.entries(extraHeaders)) res.setHeader(name, value);
  res.end(body);
}

class BodyError extends Error {}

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
        reject(new BodyError('request body too large'));
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', (error) => reject(error));
  });
}

function parseJsonBody(raw: string): unknown {
  if (raw.trim().length === 0) throw new ClaimError('INVALID_REQUEST', 'request body is required');
  try {
    return JSON.parse(raw) as unknown;
  } catch {
    throw new ClaimError('INVALID_REQUEST', 'request body is not valid JSON');
  }
}

function bodyStringField(body: unknown, key: string): string | null {
  if (body === null || typeof body !== 'object' || Array.isArray(body)) return null;
  const value = (body as Record<string, unknown>)[key];
  return typeof value === 'string' ? value : null;
}

function safeDecodeSegment(raw: string): string {
  try {
    return decodeURIComponent(raw);
  } catch {
    throw new ClaimError('INVALID_REQUEST', 'invalid path parameter encoding');
  }
}

export function createClaimServer(deps: ClaimServerDeps): ClaimServer {
  const { service, config } = deps;
  const log = deps.logger;
  const limiter = new RateLimiter(config.rateLimit.windowMs);
  const inFlight = new Set<Promise<void>>();

  const consumeGlobal = (): void => {
    const global = limiter.consume('global', config.rateLimit.globalMax);
    if (!global.allowed) {
      throw new ClaimError('RATE_LIMITED', 'rate limit exceeded', {
        retryAfter: global.retryAfterSeconds,
      });
    }
  };

  const entriesForVerifiedSubject = (subject: VerifiedRateLimitSubject): RateLimitEntry[] => {
    const entries: RateLimitEntry[] = [];
    if (subject.evmAddress !== undefined) {
      entries.push({
        key: `evm:${subject.evmAddress.toLowerCase()}`,
        max: config.rateLimit.perAddressMax,
      });
    }
    if (subject.solanaAddress !== undefined) {
      entries.push({ key: `solana:${subject.solanaAddress}`, max: config.rateLimit.perSolanaMax });
    }
    return entries;
  };

  const preflightSubjectKeysFor = (pathname: string, body: unknown): RateLimitEntry[] => {
    const entries: RateLimitEntry[] = [];
    if (pathname === `${BASE_PATH}/solana/bindings`) {
      const evmAddress = bodyStringField(body, 'evmAddress');
      if (evmAddress !== null && isValidEvmAddress(evmAddress)) {
        entries.push({
          key: `evm:${evmAddress.toLowerCase()}`,
          max: config.rateLimit.perAddressMax,
        });
      }
      const solanaAddress = bodyStringField(body, 'solanaAddress');
      if (solanaAddress !== null) {
        entries.push({ key: `solana:${solanaAddress}`, max: config.rateLimit.perSolanaMax });
      }
      return entries;
    }
    if (
      pathname === `${BASE_PATH}/merkle/authorizations` ||
      pathname === `${BASE_PATH}/vouchers/authorizations`
    ) {
      const account = bodyStringField(body, 'account');
      if (account !== null && isValidEvmAddress(account)) {
        entries.push({
          key: `evm:${account.toLowerCase()}`,
          max: config.rateLimit.perAddressMax,
        });
      }
    }
    return entries;
  };

  const handler = async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
    const requestId = randomUUID();
    const startedAt = Date.now();
    const method = req.method ?? 'GET';
    const url = new URL(req.url ?? '/', 'http://localhost');
    const pathname = url.pathname;
    const logPath = pathname.slice(0, 128);
    let status = 500;
    let errorCode: string | null = null;
    try {
      if (!tokenMatches(req.headers.authorization, config.apiToken)) {
        throw new ClaimError('UNAUTHORIZED', 'invalid or missing bearer token');
      }
      consumeGlobal();
      let result: { status: number; body: unknown };
      if (method === 'GET' && pathname === `${BASE_PATH}/config`) {
        result = { status: 200, body: await service.getConfig() };
      } else if (method === 'GET') {
        const accountMatch = /^\/v1\/airdrop\/accounts\/([^/]+)$/.exec(pathname);
        const solanaMatch = /^\/v1\/airdrop\/solana\/([^/]+)$/.exec(pathname);
        if (accountMatch !== null) {
          const address = safeDecodeSegment(accountMatch[1]!);
          result = { status: 200, body: await service.getAccount(address) };
        } else if (solanaMatch !== null) {
          const address = safeDecodeSegment(solanaMatch[1]!);
          result = { status: 200, body: await service.getSolanaAccount(address) };
        } else {
          throw new ClaimError('NOT_FOUND', 'route not found');
        }
      } else if (method === 'POST') {
        let raw: string;
        try {
          raw = await readBody(req);
        } catch (error) {
          if (error instanceof BodyError) {
            throw new ClaimError('INVALID_REQUEST', 'request body too large');
          }
          throw new ClaimError('INVALID_REQUEST', 'request body could not be read');
        }
        const body = parseJsonBody(raw);
        const signedRoutes: Record<
          string,
          (
            value: unknown,
            options: { onVerified: (subject: VerifiedRateLimitSubject) => void },
          ) => Promise<unknown>
        > = {
          [`${BASE_PATH}/merkle/authorizations`]: (value, options) =>
            service.authorizeMerkle(value, options),
          [`${BASE_PATH}/solana/bindings`]: (value, options) => service.bindSolana(value, options),
          [`${BASE_PATH}/vouchers/authorizations`]: (value, options) =>
            service.authorizeVoucher(value, options),
        };
        const unsignedRoutes: Record<string, (value: unknown) => Promise<unknown>> = {
          [`${BASE_PATH}/merkle/claims`]: (value) => service.reportMerkleClaim(value),
          [`${BASE_PATH}/vouchers/claims`]: (value) => service.reportVoucherClaim(value),
        };
        const signedRun = signedRoutes[pathname];
        const unsignedRun = unsignedRoutes[pathname];
        if (signedRun === undefined && unsignedRun === undefined) {
          throw new ClaimError('NOT_FOUND', 'route not found');
        }
        if (unsignedRun !== undefined) {
          result = { status: 200, body: await unsignedRun(body) };
        } else {
          const subjectKeys = preflightSubjectKeysFor(pathname, body);
          const preflight = limiter.hasCapacity(subjectKeys);
          if (!preflight.allowed) {
            throw new ClaimError('RATE_LIMITED', 'rate limit exceeded', {
              retryAfter: preflight.retryAfterSeconds,
            });
          }
          const response = await signedRun!(body, {
            onVerified: (verified) => {
              const charged = limiter.consumeMany(entriesForVerifiedSubject(verified));
              if (!charged.allowed) {
                throw new ClaimError('RATE_LIMITED', 'rate limit exceeded', {
                  retryAfter: charged.retryAfterSeconds,
                });
              }
            },
          });
          result = { status: 200, body: response };
        }
      } else {
        throw new ClaimError('NOT_FOUND', 'route not found');
      }
      status = result.status;
      sendJson(res, result.status, result.body);
    } catch (error) {
      const extraHeaders: Record<string, string> = {};
      if (error instanceof ClaimError) {
        status = error.status;
        errorCode = error.code;
        if (error.code === 'RATE_LIMITED') {
          const retryAfter = Number(error.details.retryAfter ?? 1);
          extraHeaders['retry-after'] = String(Number.isFinite(retryAfter) ? retryAfter : 1);
        }
        sendJson(
          res,
          error.status,
          {
            error: {
              code: error.code,
              message: error.message,
              details: error.details,
            },
            requestId,
          },
          extraHeaders,
        );
      } else {
        status = 500;
        errorCode = 'INTERNAL_ERROR';
        log?.error(
          {
            requestId,
            method,
            path: logPath,
            error: errorMessageOf(error),
          },
          'claim api request crashed',
        );
        sendJson(res, 500, {
          error: {
            code: 'INTERNAL_ERROR',
            message: 'internal error',
            details: {},
          },
          requestId,
        });
      }
    } finally {
      log?.info(
        {
          requestId,
          method,
          path: logPath,
          status,
          errorCode,
          durationMs: Date.now() - startedAt,
        },
        'claim api request',
      );
    }
  };

  const server = createServer((req, res) => {
    const task = handler(req, res).catch((error: unknown) => {
      log?.error({ error: errorMessageOf(error) }, 'claim api unhandled error');
      if (!res.headersSent)
        sendJson(res, 500, {
          error: { code: 'INTERNAL_ERROR', message: 'internal error', details: {} },
        });
      else res.end();
    });
    inFlight.add(task);
    const remove = (): void => {
      inFlight.delete(task);
    };
    task.then(remove, remove);
  });

  const waitForIdle = async (): Promise<void> => {
    while (inFlight.size > 0) {
      await Promise.allSettled([...inFlight]);
    }
  };

  const forceClose = (): void => {
    server.closeAllConnections();
  };

  return {
    handler,
    async start(port = config.apiPort, host = config.apiHost) {
      if (server.listening) {
        const current = server.address();
        if (current !== null && typeof current !== 'string') return current.port;
        return port;
      }
      await new Promise<void>((resolve, reject) => {
        const onError = (error: Error): void => {
          server.off('listening', onListening);
          reject(error);
        };
        const onListening = (): void => {
          server.off('error', onError);
          resolve();
        };
        server.once('error', onError);
        server.once('listening', onListening);
        server.listen(port, host);
      });
      const address = server.address();
      if (address === null || typeof address === 'string') {
        throw new Error('claim server did not report its bound address');
      }
      return address.port;
    },
    async close() {
      if (!server.listening) {
        await waitForIdle();
        return;
      }
      const closed = new Promise<void>((resolve, reject) => {
        server.close((error) => (error === undefined ? resolve() : reject(error)));
      });
      server.closeIdleConnections();
      await waitForIdle();
      server.closeIdleConnections();
      await closed;
    },
    forceClose,
    waitForIdle,
    address() {
      const address = server.address();
      if (address === null || typeof address === 'string') return null;
      return { address: address.address, port: address.port };
    },
  };
}

import { timingSafeEqual } from 'node:crypto';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';

import type { Logger } from 'pino';

import { isValidBytes32, isValidEvmAddress } from './auth.ts';
import type { AirdropConfig } from './config.ts';
import { AirdropError } from './errors.ts';
import {
  createUpstashRedisRateLimitStore,
  MemoryRateLimitStore,
  RateLimitBackendError,
  type RateLimitDecision,
  type RateLimitEntry,
  type RateLimitStore,
} from '../http/rate-limit.ts';
import { normalizeRequestId, runWithRequestId } from '../http/request-context.ts';
import { errorMessageOf } from '../redact.ts';
import type { AirdropService, VerifiedRateLimitSubject } from './service.ts';

const MAX_BODY_BYTES = 64 * 1024;
const BASE_PATH = '/v1/airdrop';
const MAX_ACCOUNT_CACHE_ENTRIES = 2_000;
const PREAUTH_GLOBAL_MAX = 120;
const PREAUTH_IP_MAX = 30;

interface AirdropServerDeps {
  service: AirdropService;
  config: AirdropConfig;
  logger?: Logger | undefined;
  rateLimitStore?: RateLimitStore | undefined;
}

export interface AirdropServer {
  start(port?: number, host?: string): Promise<number>;
  close(): Promise<void>;
  forceClose(): void;
  address(): { address: string; port: number } | null;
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
  if (raw.trim().length === 0)
    throw new AirdropError('INVALID_REQUEST', 'request body is required');
  try {
    return JSON.parse(raw) as unknown;
  } catch {
    throw new AirdropError('INVALID_REQUEST', 'request body is not valid JSON');
  }
}

function bodyStringField(body: unknown, key: string): string | null {
  if (body === null || typeof body !== 'object' || Array.isArray(body)) return null;
  const value = (body as Record<string, unknown>)[key];
  return typeof value === 'string' ? value : null;
}

function bodyIntField(body: unknown, key: string): number | null {
  if (body === null || typeof body !== 'object' || Array.isArray(body)) return null;
  const value = (body as Record<string, unknown>)[key];
  if (typeof value === 'number' && Number.isInteger(value)) return value;
  if (typeof value === 'string' && /^[0-9]{1,16}$/.test(value)) return Number(value);
  return null;
}

function resolveClientIp(req: IncomingMessage): string | null {
  const forwarded = req.headers['x-forwarded-for'];
  const raw = Array.isArray(forwarded) ? forwarded[0] : forwarded;
  if (typeof raw === 'string' && raw.trim().length > 0) {
    const first = raw.split(',')[0]?.trim();
    if (first !== undefined && first.length > 0 && first.length <= 64) return first;
  }
  const remote = req.socket?.remoteAddress?.trim();
  return remote && remote.length <= 64 ? remote : null;
}

function safeDecodeSegment(raw: string): string {
  try {
    return decodeURIComponent(raw);
  } catch {
    throw new AirdropError('INVALID_REQUEST', 'invalid path parameter encoding');
  }
}

export function createAirdropServer(deps: AirdropServerDeps): AirdropServer {
  const { service, config } = deps;
  const log = deps.logger;
  const fallbackReadLimiter = new MemoryRateLimitStore(config.rateLimit.windowMs);
  const limiter: RateLimitStore =
    deps.rateLimitStore ??
    (config.rateLimit.redisRestUrl !== undefined && config.rateLimit.redisRestToken !== undefined
      ? createUpstashRedisRateLimitStore({
          restUrl: config.rateLimit.redisRestUrl,
          restToken: config.rateLimit.redisRestToken,
          windowMs: config.rateLimit.windowMs,
        })
      : fallbackReadLimiter);
  const accountCache = new Map<string, { expiresAt: number; value: unknown }>();
  const accountInFlight = new Map<string, Promise<unknown>>();
  let accountCacheGeneration = 0;
  const inFlight = new Set<Promise<void>>();
  const maxInFlight = config.maxInFlight ?? 16;

  const getCachedAccount = (key: string): unknown | undefined => {
    const cacheMs = config.accountCacheMs ?? 0;
    if (cacheMs <= 0) return undefined;
    const entry = accountCache.get(key);
    if (entry === undefined) return undefined;
    if (entry.expiresAt <= Date.now()) {
      accountCache.delete(key);
      return undefined;
    }
    return entry.value;
  };

  const setCachedAccount = (key: string, value: unknown): void => {
    const cacheMs = config.accountCacheMs ?? 0;
    if (cacheMs <= 0) return;
    if (accountCache.size >= MAX_ACCOUNT_CACHE_ENTRIES) {
      const now = Date.now();
      for (const [k, v] of accountCache) {
        if (v.expiresAt <= now) accountCache.delete(k);
      }
      while (accountCache.size >= MAX_ACCOUNT_CACHE_ENTRIES) {
        const oldest = accountCache.keys().next().value as string | undefined;
        if (oldest === undefined) break;
        accountCache.delete(oldest);
      }
    }
    accountCache.set(key, { expiresAt: Date.now() + cacheMs, value });
  };

  const invalidateAccountCache = (
    evmAddress?: string | null,
    solanaAddress?: string | null,
  ): void => {
    const keys: string[] = [];
    if (evmAddress) keys.push(`evm:${evmAddress.toLowerCase()}`);
    if (solanaAddress) keys.push(`solana:${solanaAddress}`);
    if (keys.length === 0) return;
    accountCacheGeneration += 1;
    for (const key of keys) {
      accountCache.delete(key);
      accountInFlight.delete(key);
    }
  };

  const loadCachedAccount = async (key: string, load: () => Promise<unknown>): Promise<unknown> => {
    const cached = getCachedAccount(key);
    if (cached !== undefined) return cached;
    const pending = accountInFlight.get(key);
    if (pending !== undefined) return pending;
    const generation = accountCacheGeneration;
    const promise = load()
      .then((value) => {
        if (accountCacheGeneration === generation) setCachedAccount(key, value);
        return value;
      })
      .finally(() => {
        if (accountInFlight.get(key) === promise) accountInFlight.delete(key);
      });
    accountInFlight.set(key, promise);
    return promise;
  };

  const consumeGlobal = async (isWriteRoute: boolean): Promise<'allowed' | 'store_unavailable'> => {
    let global: RateLimitDecision;
    const globalKey = isWriteRoute ? 'global:write' : 'global:read';
    try {
      global = await limiter.consume(globalKey, config.rateLimit.globalMax);
    } catch (error) {
      if (error instanceof RateLimitBackendError) {
        if (isWriteRoute) {
          throw new AirdropError('RPC_UNAVAILABLE', 'rate limit backend unavailable');
        }
        global = await fallbackReadLimiter.consume(globalKey, config.rateLimit.globalMax);
        if (!global.allowed) {
          throw new AirdropError('RATE_LIMITED', 'rate limit exceeded', {
            retryAfter: global.retryAfterSeconds,
          });
        }
        return 'store_unavailable';
      }
      throw error;
    }
    if (!global.allowed) {
      throw new AirdropError('RATE_LIMITED', 'rate limit exceeded', {
        retryAfter: global.retryAfterSeconds,
      });
    }
    return 'allowed';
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

  const routeActionFor = (method: string, pathname: string): string => {
    if (method === 'GET' && pathname === `${BASE_PATH}/config`) return 'get_config';
    if (method === 'GET' && pathname.startsWith(`${BASE_PATH}/accounts/`)) return 'get_account';
    if (method === 'GET' && pathname.startsWith(`${BASE_PATH}/solana/`))
      return 'get_solana_account';
    if (method === 'POST' && pathname === `${BASE_PATH}/accounts/vouchers`) {
      return 'get_account_vouchers';
    }
    if (method === 'POST' && pathname === `${BASE_PATH}/solana/lookup`) {
      return 'lookup_solana_binding';
    }
    if (method === 'POST' && pathname === `${BASE_PATH}/merkle/authorizations`) {
      return 'authorize_merkle';
    }
    if (method === 'POST' && pathname === `${BASE_PATH}/merkle/claims`)
      return 'report_merkle_claim';
    if (method === 'POST' && pathname === `${BASE_PATH}/solana/bindings`) return 'bind_solana';
    if (method === 'POST' && pathname === `${BASE_PATH}/vouchers/authorizations`) {
      return 'authorize_voucher';
    }
    if (method === 'POST' && pathname === `${BASE_PATH}/vouchers/claims`) {
      return 'report_voucher_claim';
    }
    return 'unknown';
  };

  const handler = async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
    const requestId = normalizeRequestId(req.headers['x-request-id']);
    return await runWithRequestId(requestId, async () => {
      const startedAt = Date.now();
      const method = req.method ?? 'GET';
      const url = new URL(req.url ?? '/', 'http://localhost');
      const pathname = url.pathname;
      const logPath = pathname.slice(0, 128);
      const action = routeActionFor(method, pathname);
      const clientIp = resolveClientIp(req);
      let actor: string | null = null;
      let chainId: number | null = null;
      let txHash: string | null = null;
      let rateLimitResult:
        | 'allowed'
        | 'global_limited'
        | 'subject_limited'
        | 'cooldown_limited'
        | 'store_unavailable'
        | 'skipped' = 'skipped';
      let status = 500;
      let errorCode: string | null = null;
      let suppressRequestLog = false;
      try {
        if (!tokenMatches(req.headers.authorization, config.apiToken)) {
          const preAuth = await fallbackReadLimiter.consumeMany([
            { key: 'preauth:global', max: PREAUTH_GLOBAL_MAX },
            { key: `preauth:ip:${clientIp ?? 'unknown'}`, max: PREAUTH_IP_MAX },
          ]);
          if (!preAuth.allowed) {
            rateLimitResult = 'global_limited';
            suppressRequestLog = true;
            throw new AirdropError('RATE_LIMITED', 'rate limit exceeded', {
              retryAfter: preAuth.retryAfterSeconds,
            });
          }
          throw new AirdropError('UNAUTHORIZED', 'invalid or missing bearer token');
        }
        try {
          rateLimitResult = await consumeGlobal(method === 'POST');
        } catch (error) {
          if (error instanceof AirdropError && error.code === 'RATE_LIMITED') {
            rateLimitResult = 'global_limited';
          } else if (error instanceof AirdropError && error.code === 'RPC_UNAVAILABLE') {
            rateLimitResult = 'store_unavailable';
          }
          throw error;
        }
        if (inFlight.size > maxInFlight) {
          rateLimitResult = 'global_limited';
          throw new AirdropError('RATE_LIMITED', 'airdrop service is busy', {
            retryAfter: 1,
          });
        }
        let result: { status: number; body: unknown };
        if (method === 'GET' && pathname === `${BASE_PATH}/config`) {
          result = { status: 200, body: await service.getConfig() };
        } else if (method === 'GET') {
          const accountMatch = /^\/v1\/airdrop\/accounts\/([^/]+)$/.exec(pathname);
          const solanaMatch = /^\/v1\/airdrop\/solana\/([^/]+)$/.exec(pathname);
          if (accountMatch !== null) {
            const address = safeDecodeSegment(accountMatch[1]!);
            if (isValidEvmAddress(address)) actor = address.toLowerCase();
            const cacheKey = isValidEvmAddress(address) ? `evm:${address.toLowerCase()}` : null;
            result = {
              status: 200,
              body:
                cacheKey === null
                  ? await service.getAccount(address)
                  : await loadCachedAccount(cacheKey, () => service.getAccount(address)),
            };
          } else if (solanaMatch !== null) {
            const address = safeDecodeSegment(solanaMatch[1]!);
            actor = address.slice(0, 64);
            const cacheKey = `solana:${address}`;
            result = {
              status: 200,
              body: await loadCachedAccount(cacheKey, () => service.getSolanaAccount(address)),
            };
          } else {
            throw new AirdropError('NOT_FOUND', 'route not found');
          }
        } else if (method === 'POST') {
          let raw: string;
          try {
            raw = await readBody(req);
          } catch (error) {
            if (error instanceof BodyError) {
              throw new AirdropError('INVALID_REQUEST', 'request body too large');
            }
            throw new AirdropError('INVALID_REQUEST', 'request body could not be read');
          }
          const body = parseJsonBody(raw);
          const bodyAccount =
            bodyStringField(body, 'account') ?? bodyStringField(body, 'evmAddress');
          const bodySolana = bodyStringField(body, 'solanaAddress');
          const bodyTxHash = bodyStringField(body, 'txHash');

          const signedRoutes: Record<
            string,
            (
              value: unknown,
              options: { onVerified: (subject: VerifiedRateLimitSubject) => Promise<void> },
            ) => Promise<unknown>
          > = {
            [`${BASE_PATH}/accounts/vouchers`]: (value, options) =>
              service.getAccountVouchers(value, options),
            [`${BASE_PATH}/solana/lookup`]: (value, options) =>
              service.lookupSolanaBinding(value, options),
            [`${BASE_PATH}/merkle/authorizations`]: (value, options) =>
              service.authorizeMerkle(value, options),
            [`${BASE_PATH}/solana/bindings`]: (value, options) =>
              service.bindSolana(value, options),
            [`${BASE_PATH}/vouchers/authorizations`]: (value, options) =>
              service.authorizeVoucher(value, options),
          };
          const reportRoutes: Record<
            string,
            (value: unknown, options: { reserveReport: () => Promise<void> }) => Promise<unknown>
          > = {
            [`${BASE_PATH}/merkle/claims`]: (value, options) =>
              service.reportMerkleClaim(value, options),
            [`${BASE_PATH}/vouchers/claims`]: (value, options) =>
              service.reportVoucherClaim(value, options),
          };
          const signedRun = signedRoutes[pathname];
          const reportRun = reportRoutes[pathname];
          if (signedRun === undefined && reportRun === undefined) {
            throw new AirdropError('NOT_FOUND', 'route not found');
          }
          if (reportRun !== undefined) {
            const reportCooldownMs = config.rateLimit.reportCooldownMs ?? 10_000;
            const reportChainId = bodyIntField(body, 'chainId');
            const reportAccount =
              bodyAccount !== null && isValidEvmAddress(bodyAccount)
                ? bodyAccount.toLowerCase()
                : null;
            const reportTxHash =
              bodyTxHash !== null && isValidBytes32(bodyTxHash) ? bodyTxHash.toLowerCase() : null;
            const reserveReport = async (): Promise<void> => {
              if (
                reportCooldownMs <= 0 ||
                reportChainId === null ||
                reportAccount === null ||
                reportTxHash === null
              ) {
                return;
              }
              const key = `report:${reportChainId}:${reportAccount}:${reportTxHash}`;
              let decision: RateLimitDecision;
              try {
                decision = await limiter.consume(key, 1, reportCooldownMs);
              } catch (error) {
                if (error instanceof RateLimitBackendError) {
                  rateLimitResult = 'store_unavailable';
                  throw new AirdropError('RPC_UNAVAILABLE', 'rate limit backend unavailable');
                }
                throw error;
              }
              if (!decision.allowed) {
                rateLimitResult = 'cooldown_limited';
                throw new AirdropError('RATE_LIMITED', 'transaction report cooldown active', {
                  retryAfter: decision.retryAfterSeconds,
                });
              }
            };
            const response = await reportRun(body, { reserveReport });
            if (response !== null && typeof response === 'object' && !Array.isArray(response)) {
              const record = response as Record<string, unknown>;
              if (typeof record.account === 'string') {
                actor = record.account.toLowerCase();
              }
              if (typeof record.chainId === 'number') chainId = record.chainId;
              if (typeof record.txHash === 'string') txHash = record.txHash.toLowerCase();
            }
            invalidateAccountCache(bodyAccount, bodySolana);
            result = { status: 200, body: response };
          } else {
            const response = await signedRun!(body, {
              onVerified: async (verified) => {
                if (verified.evmAddress !== undefined) {
                  actor = verified.evmAddress.toLowerCase();
                } else if (verified.solanaAddress !== undefined) {
                  actor = verified.solanaAddress;
                }
                chainId = bodyIntField(body, 'targetChainId') ?? bodyIntField(body, 'chainId');
                const entries = entriesForVerifiedSubject(verified);
                const lookupSubject =
                  pathname === `${BASE_PATH}/accounts/vouchers`
                    ? verified.evmAddress
                    : pathname === `${BASE_PATH}/solana/lookup`
                      ? verified.solanaAddress
                      : undefined;
                const lookupNonce = bodyStringField(body, 'nonce');
                const lookupDeadline = bodyIntField(body, 'deadline');
                if (
                  lookupSubject !== undefined &&
                  lookupNonce !== null &&
                  isValidBytes32(lookupNonce) &&
                  lookupDeadline !== null
                ) {
                  const ttlMs = Math.max(
                    1_000,
                    (lookupDeadline - Math.floor(Date.now() / 1_000)) * 1_000 + 1_000,
                  );
                  entries.push({
                    key: `lookup:${pathname}:${
                      pathname === `${BASE_PATH}/solana/lookup`
                        ? lookupSubject
                        : lookupSubject.toLowerCase()
                    }:${lookupNonce.toLowerCase()}`,
                    max: 1,
                    windowMs: ttlMs,
                  });
                }
                let charged: RateLimitDecision;
                try {
                  charged = await limiter.consumeMany(entries);
                } catch (error) {
                  if (error instanceof RateLimitBackendError) {
                    rateLimitResult = 'store_unavailable';
                    throw new AirdropError('RPC_UNAVAILABLE', 'rate limit backend unavailable');
                  }
                  throw error;
                }
                if (!charged.allowed) {
                  rateLimitResult = 'subject_limited';
                  throw new AirdropError('RATE_LIMITED', 'rate limit exceeded', {
                    retryAfter: charged.retryAfterSeconds,
                  });
                }
              },
            });
            if (
              pathname === `${BASE_PATH}/merkle/authorizations` ||
              pathname === `${BASE_PATH}/solana/bindings`
            ) {
              invalidateAccountCache(bodyAccount, bodySolana);
            }
            result = { status: 200, body: response };
          }
        } else {
          throw new AirdropError('NOT_FOUND', 'route not found');
        }
        status = result.status;
        sendJson(res, result.status, result.body, { 'x-request-id': requestId });
      } catch (error) {
        const extraHeaders: Record<string, string> = { 'x-request-id': requestId };
        if (error instanceof AirdropError) {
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
              action,
              actor,
              chainId,
              txHash,
              rateLimitResult,
              clientIp,
              error: errorMessageOf(error),
            },
            'airdrop api request crashed',
          );
          sendJson(
            res,
            500,
            {
              error: {
                code: 'INTERNAL_ERROR',
                message: 'internal error',
                details: {},
              },
              requestId,
            },
            extraHeaders,
          );
        }
      } finally {
        if (!suppressRequestLog) {
          log?.info(
            {
              requestId,
              method,
              path: logPath,
              action,
              actor,
              chainId,
              txHash,
              rateLimitResult,
              clientIp,
              status,
              errorCode,
              durationMs: Date.now() - startedAt,
            },
            'airdrop api request',
          );
        }
      }
    });
  };

  const server = createServer((req, res) => {
    const task = handler(req, res).catch((error: unknown) => {
      log?.error({ error: errorMessageOf(error) }, 'airdrop api unhandled error');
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
  server.requestTimeout = 15_000;
  server.headersTimeout = 10_000;
  server.keepAliveTimeout = 5_000;

  const waitForIdle = async (): Promise<void> => {
    while (inFlight.size > 0) {
      await Promise.allSettled([...inFlight]);
    }
  };

  const forceClose = (): void => {
    server.closeAllConnections();
  };

  return {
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
        throw new Error('airdrop server did not report its bound address');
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
    address() {
      const address = server.address();
      if (address === null || typeof address === 'string') return null;
      return { address: address.address, port: address.port };
    },
  };
}

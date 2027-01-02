import { DEFAULT_ALLOWED_NOTIFY_CHAIN_IDS, NOTIFY_BIND_TOKEN_TTL_SECONDS } from '../notify/auth.ts';
import { parseBotUsername } from '../notify/config.ts';

export const ACCOUNT_API_PORT = 4178;
export const ACCOUNT_API_BASE_PATH = '/v1/account';

const DEFAULT_API_HOST = '127.0.0.1';
const DEFAULT_CACHE_TTL_MS = 3_600_000;
const DEFAULT_CACHE_MAX_ENTRIES = 10_000;
const DEFAULT_MAX_IN_FLIGHT = 32;
const DEFAULT_SHUTDOWN_GRACE_MS = 20_000;
const DEFAULT_RATE_WINDOW_MS = 60_000;
const DEFAULT_RATE_GLOBAL_MAX = 600;
const DEFAULT_RATE_IP_MAX = 30;
const DEFAULT_RATE_ADDRESS_MAX = 10;

export class AccountConfigError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'AccountConfigError';
  }
}

export interface AccountRateLimitConfig {
  windowMs: number;
  globalMax: number;
  perIpMax: number;
  perAddressMax: number;
  redisRestUrl?: string | undefined;
  redisRestToken?: string | undefined;
}

export interface AccountReferralConfig {
  cacheTtlMs: number;
  cacheMaxEntries: number;
}

export interface AccountNotifyConfig {
  botUsername: string;
  bindTokenTtlSeconds: number;
}

export interface AccountApiConfig {
  apiHost: string;
  apiPort: number;
  apiToken: string;
  appDomain: string;
  allowedChainIds: ReadonlySet<number>;
  maxInFlight: number;
  shutdownGraceMs: number;
  referral: AccountReferralConfig;
  notify: AccountNotifyConfig | null;
  rateLimit: AccountRateLimitConfig;
}

function parsePositiveIntEnv(
  env: Record<string, string | undefined>,
  name: string,
  fallback: number,
  options: { allowZero?: boolean } = {},
): number {
  const raw = env[name]?.trim();
  if (raw === undefined || raw === '') return fallback;
  if (!/^[0-9]+$/.test(raw)) {
    throw new AccountConfigError(`${name} must be an integer`);
  }
  const value = Number(raw);
  const min = options.allowZero === true ? 0 : 1;
  if (!Number.isSafeInteger(value) || value < min) {
    throw new AccountConfigError(`${name} must be >= ${min}`);
  }
  return value;
}

function parseAllowedChainIds(raw: string | undefined): ReadonlySet<number> {
  const trimmed = raw?.trim();
  if (trimmed === undefined || trimmed === '') {
    return new Set<number>(DEFAULT_ALLOWED_NOTIFY_CHAIN_IDS);
  }
  const ids = new Set<number>();
  for (const part of trimmed.split(',')) {
    const item = part.trim();
    if (!/^[1-9][0-9]*$/.test(item)) {
      throw new AccountConfigError(`invalid chainId in ACCOUNT_ALLOWED_CHAIN_IDS: ${item}`);
    }
    const parsed = Number(item);
    if (!Number.isSafeInteger(parsed)) {
      throw new AccountConfigError(`unsafe chainId in ACCOUNT_ALLOWED_CHAIN_IDS: ${item}`);
    }
    ids.add(parsed);
  }
  if (ids.size === 0) {
    throw new AccountConfigError('ACCOUNT_ALLOWED_CHAIN_IDS must contain at least one chainId');
  }
  return ids;
}

function normalizeLoopbackHost(host: string): string | null {
  const normalized = host.trim().toLowerCase();
  if (normalized === 'localhost' || normalized === '127.0.0.1' || normalized === '::1') {
    return normalized;
  }
  if (normalized === '[::1]') {
    return '::1';
  }
  return null;
}

export function loadAccountApiConfig(
  env: Record<string, string | undefined> = process.env,
): AccountApiConfig {
  const apiToken = (env.ACCOUNT_API_TOKEN ?? '').trim();
  const minTokenBytes = env.NODE_ENV === 'production' ? 32 : 16;
  if (Buffer.byteLength(apiToken, 'utf8') < minTokenBytes) {
    throw new AccountConfigError(
      `ACCOUNT_API_TOKEN is required and must be at least ${minTokenBytes} bytes`,
    );
  }
  const appDomain = (env.ACCOUNT_APP_DOMAIN ?? '').trim();
  if (appDomain.length === 0) {
    throw new AccountConfigError('ACCOUNT_APP_DOMAIN is required');
  }
  const rawApiHost = (env.ACCOUNT_API_HOST ?? '').trim() || DEFAULT_API_HOST;
  const apiHost = normalizeLoopbackHost(rawApiHost);
  if (apiHost === null) {
    throw new AccountConfigError(
      'ACCOUNT_API_HOST must bind loopback behind Cloudflare Tunnel + Access',
    );
  }
  const apiPort = parsePositiveIntEnv(env, 'ACCOUNT_API_PORT', ACCOUNT_API_PORT);
  if (apiPort > 65_535) {
    throw new AccountConfigError('ACCOUNT_API_PORT must be <= 65535');
  }

  const redisRestUrl = env.UPSTASH_REDIS_REST_URL?.trim() ?? '';
  const redisRestToken = env.UPSTASH_REDIS_REST_TOKEN?.trim() ?? '';
  if (redisRestUrl.length > 0 !== redisRestToken.length > 0) {
    throw new AccountConfigError(
      'UPSTASH_REDIS_REST_URL and UPSTASH_REDIS_REST_TOKEN must be set together',
    );
  }
  if (redisRestUrl.length > 0) {
    let parsedRedis: URL;
    try {
      parsedRedis = new URL(redisRestUrl);
    } catch {
      throw new AccountConfigError('UPSTASH_REDIS_REST_URL must be a valid URL');
    }
    if (parsedRedis.protocol !== 'http:' && parsedRedis.protocol !== 'https:') {
      throw new AccountConfigError('UPSTASH_REDIS_REST_URL must use http or https');
    }
    if (env.NODE_ENV === 'production' && parsedRedis.protocol !== 'https:') {
      throw new AccountConfigError('production UPSTASH_REDIS_REST_URL must use https');
    }
  }

  const rawBotUsername = (env.TELEGRAM_NOTIFY_BOT_USERNAME ?? '').trim();
  let notify: AccountNotifyConfig | null = null;
  if (rawBotUsername.length > 0) {
    try {
      notify = {
        botUsername: parseBotUsername(env),
        bindTokenTtlSeconds: parsePositiveIntEnv(
          env,
          'NOTIFY_BIND_TOKEN_TTL_SECONDS',
          NOTIFY_BIND_TOKEN_TTL_SECONDS,
        ),
      };
    } catch (error) {
      throw new AccountConfigError(
        error instanceof Error ? error.message : 'invalid TELEGRAM_NOTIFY_BOT_USERNAME',
      );
    }
  }

  return {
    apiHost,
    apiPort,
    apiToken,
    appDomain,
    allowedChainIds: parseAllowedChainIds(env.ACCOUNT_ALLOWED_CHAIN_IDS),
    maxInFlight: parsePositiveIntEnv(env, 'ACCOUNT_API_MAX_IN_FLIGHT', DEFAULT_MAX_IN_FLIGHT),
    shutdownGraceMs: parsePositiveIntEnv(
      env,
      'ACCOUNT_API_SHUTDOWN_GRACE_MS',
      DEFAULT_SHUTDOWN_GRACE_MS,
    ),
    referral: {
      cacheTtlMs: parsePositiveIntEnv(env, 'REFERRAL_CACHE_TTL_MS', DEFAULT_CACHE_TTL_MS, {
        allowZero: true,
      }),
      cacheMaxEntries: parsePositiveIntEnv(
        env,
        'REFERRAL_CACHE_MAX_ENTRIES',
        DEFAULT_CACHE_MAX_ENTRIES,
      ),
    },
    notify,
    rateLimit: {
      windowMs: parsePositiveIntEnv(env, 'ACCOUNT_RATE_WINDOW_MS', DEFAULT_RATE_WINDOW_MS),
      globalMax: parsePositiveIntEnv(env, 'ACCOUNT_RATE_GLOBAL_MAX', DEFAULT_RATE_GLOBAL_MAX),
      perIpMax: parsePositiveIntEnv(env, 'ACCOUNT_RATE_IP_MAX', DEFAULT_RATE_IP_MAX),
      perAddressMax: parsePositiveIntEnv(env, 'ACCOUNT_RATE_ADDRESS_MAX', DEFAULT_RATE_ADDRESS_MAX),
      ...(redisRestUrl.length > 0 ? { redisRestUrl, redisRestToken } : {}),
    },
  };
}

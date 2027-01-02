import {
  NOTIFY_BIND_TOKEN_TTL_SECONDS,
  NOTIFY_MAX_ADDRESSES_PER_CHAT,
  DEFAULT_ALLOWED_NOTIFY_CHAIN_IDS,
} from './auth.ts';

export const NOTIFY_API_PORT = 4179;
export const NOTIFY_API_BASE_PATH = '/v1/notify';
export const NOTIFY_ADVISORY_LOCK_KEY = 742_119_025;
export const NOTIFY_HEARTBEAT_ID = 'notify-worker';

const DEFAULT_API_HOST = '127.0.0.1';
const DEFAULT_MAX_IN_FLIGHT = 32;
const DEFAULT_SHUTDOWN_GRACE_MS = 20_000;
const DEFAULT_RATE_WINDOW_MS = 60_000;
const DEFAULT_RATE_GLOBAL_MAX = 600;
const DEFAULT_RATE_IP_MAX = 30;
const DEFAULT_RATE_ADDRESS_MAX = 10;
const DEFAULT_POLL_TIMEOUT_SECONDS = 25;
const DEFAULT_PROTECTION_SCAN_MS = 2 * 60_000;
const DEFAULT_DAO_REWARDS_SCAN_MS = 15 * 60_000;
const DEFAULT_DAO_PROPOSALS_SCAN_MS = 3 * 60_000;
const DEFAULT_DISPATCH_INTERVAL_MS = 5_000;
const DEFAULT_DISPATCH_PACE_MS = 50;
const DEFAULT_PROPOSAL_DUST_BPS = 1;
const DEFAULT_PROPOSAL_DAILY_CAP = 3;

const BOT_USERNAME_RE = /^[A-Za-z][A-Za-z0-9_]{3,31}$/;

export class NotifyConfigError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'NotifyConfigError';
  }
}

export interface NotifyRateLimitConfig {
  windowMs: number;
  globalMax: number;
  perIpMax: number;
  perAddressMax: number;
  redisRestUrl?: string | undefined;
  redisRestToken?: string | undefined;
}

export interface NotifyApiConfig {
  apiHost: string;
  apiPort: number;
  apiToken: string;
  appDomain: string;
  botUsername: string;
  allowedChainIds: ReadonlySet<number>;
  bindTokenTtlSeconds: number;
  maxInFlight: number;
  shutdownGraceMs: number;
  rateLimit: NotifyRateLimitConfig;
}

export interface NotifyWorkerConfig {
  botToken: string;
  botUsername: string;
  publicWebOrigin: string;
  maxAddressesPerChat: number;
  pollTimeoutSeconds: number;
  protectionScanMs: number;
  daoRewardsScanMs: number;
  daoProposalsScanMs: number;
  dispatchIntervalMs: number;
  dispatchPaceMs: number;
  proposalDustBps: number;
  proposalDailyCap: number;
  graphRequestTimeoutMs: number;
  shutdownGraceMs: number;
  telegramApiBaseUrl: string;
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
    throw new NotifyConfigError(`${name} must be an integer`);
  }
  const value = Number(raw);
  const min = options.allowZero === true ? 0 : 1;
  if (!Number.isSafeInteger(value) || value < min) {
    throw new NotifyConfigError(`${name} must be >= ${min}`);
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
      throw new NotifyConfigError(`invalid chainId in NOTIFY_ALLOWED_CHAIN_IDS: ${item}`);
    }
    const parsed = Number(item);
    if (!Number.isSafeInteger(parsed)) {
      throw new NotifyConfigError(`unsafe chainId in NOTIFY_ALLOWED_CHAIN_IDS: ${item}`);
    }
    ids.add(parsed);
  }
  if (ids.size === 0) {
    throw new NotifyConfigError('NOTIFY_ALLOWED_CHAIN_IDS must contain at least one chainId');
  }
  return ids;
}

function parseBotUsername(env: Record<string, string | undefined>): string {
  const raw = (env.TELEGRAM_NOTIFY_BOT_USERNAME ?? '').trim().replace(/^@/, '');
  if (!BOT_USERNAME_RE.test(raw)) {
    throw new NotifyConfigError(
      'TELEGRAM_NOTIFY_BOT_USERNAME is required and must be a valid Telegram bot username',
    );
  }
  return raw;
}

function parseWebOrigin(raw: string | undefined): string {
  const trimmed = (raw ?? '').trim().replace(/\/+$/, '');
  if (trimmed.length === 0) {
    throw new NotifyConfigError('NOTIFY_PUBLIC_WEB_ORIGIN is required');
  }
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    throw new NotifyConfigError('NOTIFY_PUBLIC_WEB_ORIGIN must be a valid URL');
  }
  if (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') {
    throw new NotifyConfigError('NOTIFY_PUBLIC_WEB_ORIGIN must use http or https');
  }
  return parsed.origin;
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

export function loadNotifyApiConfig(
  env: Record<string, string | undefined> = process.env,
): NotifyApiConfig {
  const apiToken = (env.NOTIFY_API_TOKEN ?? '').trim();
  const minTokenBytes = env.NODE_ENV === 'production' ? 32 : 16;
  if (Buffer.byteLength(apiToken, 'utf8') < minTokenBytes) {
    throw new NotifyConfigError(
      `NOTIFY_API_TOKEN is required and must be at least ${minTokenBytes} bytes`,
    );
  }
  const appDomain = (env.NOTIFY_APP_DOMAIN ?? '').trim();
  if (appDomain.length === 0) {
    throw new NotifyConfigError('NOTIFY_APP_DOMAIN is required');
  }
  const botUsername = parseBotUsername(env);
  const rawApiHost = (env.NOTIFY_API_HOST ?? '').trim() || DEFAULT_API_HOST;
  const apiHost = normalizeLoopbackHost(rawApiHost);
  if (apiHost === null) {
    throw new NotifyConfigError(
      'NOTIFY_API_HOST must bind loopback behind Cloudflare Tunnel + Access',
    );
  }
  const apiPort = parsePositiveIntEnv(env, 'NOTIFY_API_PORT', NOTIFY_API_PORT);
  if (apiPort > 65_535) {
    throw new NotifyConfigError('NOTIFY_API_PORT must be <= 65535');
  }
  const redisRestUrl = env.UPSTASH_REDIS_REST_URL?.trim() ?? '';
  const redisRestToken = env.UPSTASH_REDIS_REST_TOKEN?.trim() ?? '';
  if (redisRestUrl.length > 0 !== redisRestToken.length > 0) {
    throw new NotifyConfigError(
      'UPSTASH_REDIS_REST_URL and UPSTASH_REDIS_REST_TOKEN must be set together',
    );
  }
  if (redisRestUrl.length > 0) {
    let parsedRedis: URL;
    try {
      parsedRedis = new URL(redisRestUrl);
    } catch {
      throw new NotifyConfigError('UPSTASH_REDIS_REST_URL must be a valid URL');
    }
    if (parsedRedis.protocol !== 'http:' && parsedRedis.protocol !== 'https:') {
      throw new NotifyConfigError('UPSTASH_REDIS_REST_URL must use http or https');
    }
    if (env.NODE_ENV === 'production' && parsedRedis.protocol !== 'https:') {
      throw new NotifyConfigError('production UPSTASH_REDIS_REST_URL must use https');
    }
  }

  return {
    apiHost,
    apiPort,
    apiToken,
    appDomain,
    botUsername,
    allowedChainIds: parseAllowedChainIds(env.NOTIFY_ALLOWED_CHAIN_IDS),
    bindTokenTtlSeconds: parsePositiveIntEnv(
      env,
      'NOTIFY_BIND_TOKEN_TTL_SECONDS',
      NOTIFY_BIND_TOKEN_TTL_SECONDS,
    ),
    maxInFlight: parsePositiveIntEnv(env, 'NOTIFY_API_MAX_IN_FLIGHT', DEFAULT_MAX_IN_FLIGHT),
    shutdownGraceMs: parsePositiveIntEnv(
      env,
      'NOTIFY_API_SHUTDOWN_GRACE_MS',
      DEFAULT_SHUTDOWN_GRACE_MS,
    ),
    rateLimit: {
      windowMs: parsePositiveIntEnv(env, 'NOTIFY_RATE_LIMIT_WINDOW_MS', DEFAULT_RATE_WINDOW_MS),
      globalMax: parsePositiveIntEnv(env, 'NOTIFY_RATE_LIMIT_GLOBAL_MAX', DEFAULT_RATE_GLOBAL_MAX),
      perIpMax: parsePositiveIntEnv(env, 'NOTIFY_RATE_LIMIT_IP_MAX', DEFAULT_RATE_IP_MAX),
      perAddressMax: parsePositiveIntEnv(
        env,
        'NOTIFY_RATE_LIMIT_ADDRESS_MAX',
        DEFAULT_RATE_ADDRESS_MAX,
      ),
      ...(redisRestUrl.length > 0 ? { redisRestUrl, redisRestToken } : {}),
    },
  };
}

export function loadNotifyWorkerConfig(
  env: Record<string, string | undefined> = process.env,
): NotifyWorkerConfig {
  const botToken = (env.TELEGRAM_NOTIFY_BOT_TOKEN ?? '').trim();
  if (botToken.length === 0) {
    throw new NotifyConfigError('TELEGRAM_NOTIFY_BOT_TOKEN is required');
  }
  const botUsername = parseBotUsername(env);
  const publicWebOrigin = parseWebOrigin(env.NOTIFY_PUBLIC_WEB_ORIGIN);
  const telegramApiBaseUrl = (env.TELEGRAM_API_BASE_URL ?? 'https://api.telegram.org')
    .trim()
    .replace(/\/+$/, '');

  return {
    botToken,
    botUsername,
    publicWebOrigin,
    maxAddressesPerChat: parsePositiveIntEnv(
      env,
      'NOTIFY_MAX_ADDRESSES_PER_CHAT',
      NOTIFY_MAX_ADDRESSES_PER_CHAT,
    ),
    pollTimeoutSeconds: parsePositiveIntEnv(
      env,
      'NOTIFY_TG_POLL_TIMEOUT_SECONDS',
      DEFAULT_POLL_TIMEOUT_SECONDS,
    ),
    protectionScanMs: parsePositiveIntEnv(
      env,
      'NOTIFY_PROTECTION_SCAN_MS',
      DEFAULT_PROTECTION_SCAN_MS,
    ),
    daoRewardsScanMs: parsePositiveIntEnv(
      env,
      'NOTIFY_DAO_REWARDS_SCAN_MS',
      DEFAULT_DAO_REWARDS_SCAN_MS,
    ),
    daoProposalsScanMs: parsePositiveIntEnv(
      env,
      'NOTIFY_DAO_PROPOSALS_SCAN_MS',
      DEFAULT_DAO_PROPOSALS_SCAN_MS,
    ),
    dispatchIntervalMs: parsePositiveIntEnv(
      env,
      'NOTIFY_DISPATCH_INTERVAL_MS',
      DEFAULT_DISPATCH_INTERVAL_MS,
    ),
    dispatchPaceMs: parsePositiveIntEnv(env, 'NOTIFY_DISPATCH_PACE_MS', DEFAULT_DISPATCH_PACE_MS, {
      allowZero: true,
    }),
    proposalDustBps: parsePositiveIntEnv(
      env,
      'NOTIFY_PROPOSAL_DUST_BPS',
      DEFAULT_PROPOSAL_DUST_BPS,
      { allowZero: true },
    ),
    proposalDailyCap: parsePositiveIntEnv(
      env,
      'NOTIFY_PROPOSAL_DAILY_CAP',
      DEFAULT_PROPOSAL_DAILY_CAP,
    ),
    graphRequestTimeoutMs: parsePositiveIntEnv(env, 'GRAPH_REQUEST_TIMEOUT_MS', 15_000),
    shutdownGraceMs: parsePositiveIntEnv(
      env,
      'NOTIFY_WORKER_SHUTDOWN_GRACE_MS',
      DEFAULT_SHUTDOWN_GRACE_MS,
    ),
    telegramApiBaseUrl,
  };
}

import { DEFAULT_ALLOWED_REFERRAL_CHAIN_IDS } from './auth.ts';

export const REFERRAL_API_PORT = 4178;
export const REFERRAL_API_BASE_PATH = '/v1/referral';
const DEFAULT_API_HOST = '127.0.0.1';
const DEFAULT_CACHE_TTL_MS = 3_600_000;
const DEFAULT_CACHE_MAX_ENTRIES = 10_000;
const DEFAULT_MAX_IN_FLIGHT = 32;
const DEFAULT_SHUTDOWN_GRACE_MS = 20_000;
const DEFAULT_RATE_WINDOW_MS = 60_000;
const DEFAULT_RATE_GLOBAL_MAX = 600;
const DEFAULT_RATE_IP_MAX = 30;
const DEFAULT_RATE_ADDRESS_MAX = 10;
const DEFAULT_BACKUP_PREFIX = 'referral-codes';
const DEFAULT_BACKUP_RETENTION_DAYS = 90;

export class ReferralConfigError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ReferralConfigError';
  }
}

export interface ReferralRateLimitConfig {
  windowMs: number;
  globalMax: number;
  perIpMax: number;
  perAddressMax: number;
  redisRestUrl?: string | undefined;
  redisRestToken?: string | undefined;
}

export interface ReferralConfig {
  apiHost: string;
  apiPort: number;
  apiToken: string;
  appDomain: string;
  allowedChainIds: ReadonlySet<number>;
  cacheTtlMs: number;
  cacheMaxEntries: number;
  maxInFlight: number;
  shutdownGraceMs: number;
  rateLimit: ReferralRateLimitConfig;
}

export interface ReferralBackupConfig {
  accountId: string;
  accessKeyId: string;
  secretAccessKey: string;
  bucket: string;
  prefix: string;
  endpoint: string;
  retentionDays: number;
  healthcheckUrl?: string | undefined;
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
    throw new ReferralConfigError(`${name} must be an integer`);
  }
  const value = Number(raw);
  const min = options.allowZero === true ? 0 : 1;
  if (!Number.isSafeInteger(value) || value < min) {
    throw new ReferralConfigError(`${name} must be >= ${min}`);
  }
  return value;
}

function parseAllowedChainIds(raw: string | undefined): ReadonlySet<number> {
  const trimmed = raw?.trim();
  if (trimmed === undefined || trimmed === '') {
    return new Set<number>(DEFAULT_ALLOWED_REFERRAL_CHAIN_IDS);
  }
  const ids = new Set<number>();
  for (const part of trimmed.split(',')) {
    const item = part.trim();
    if (!/^[1-9][0-9]*$/.test(item)) {
      throw new ReferralConfigError(`invalid chainId in REFERRAL_ALLOWED_CHAIN_IDS: ${item}`);
    }
    const parsed = Number(item);
    if (!Number.isSafeInteger(parsed)) {
      throw new ReferralConfigError(`unsafe chainId in REFERRAL_ALLOWED_CHAIN_IDS: ${item}`);
    }
    ids.add(parsed);
  }
  if (ids.size === 0) {
    throw new ReferralConfigError('REFERRAL_ALLOWED_CHAIN_IDS must contain at least one chainId');
  }
  return ids;
}

export function loadReferralConfig(env: Record<string, string | undefined>): ReferralConfig {
  const apiToken = env.REFERRAL_API_TOKEN?.trim() ?? '';
  if (apiToken.length === 0) {
    throw new ReferralConfigError('REFERRAL_API_TOKEN is required');
  }
  if (env.NODE_ENV === 'production' && apiToken.length < 32) {
    throw new ReferralConfigError(
      'REFERRAL_API_TOKEN must be at least 32 characters in production',
    );
  }
  const appDomain = env.REFERRAL_APP_DOMAIN?.trim() ?? '';
  if (appDomain.length === 0) {
    throw new ReferralConfigError('REFERRAL_APP_DOMAIN is required');
  }
  const apiHost = env.REFERRAL_API_HOST?.trim() || DEFAULT_API_HOST;
  const apiPort = parsePositiveIntEnv(env, 'REFERRAL_API_PORT', REFERRAL_API_PORT);
  if (apiPort > 65_535) {
    throw new ReferralConfigError('REFERRAL_API_PORT must be <= 65535');
  }
  const redisRestUrl = env.REFERRAL_RATE_LIMIT_REDIS_REST_URL?.trim() || undefined;
  const redisRestToken = env.REFERRAL_RATE_LIMIT_REDIS_REST_TOKEN?.trim() || undefined;
  if ((redisRestUrl !== undefined) !== (redisRestToken !== undefined)) {
    throw new ReferralConfigError(
      'REFERRAL_RATE_LIMIT_REDIS_REST_URL and REFERRAL_RATE_LIMIT_REDIS_REST_TOKEN must be set together',
    );
  }
  if (redisRestUrl !== undefined) {
    try {
      const parsed = new URL(redisRestUrl);
      if (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') {
        throw new Error('bad protocol');
      }
    } catch {
      throw new ReferralConfigError(
        'REFERRAL_RATE_LIMIT_REDIS_REST_URL must be a valid HTTP(S) URL',
      );
    }
  }
  return {
    apiHost,
    apiPort,
    apiToken,
    appDomain,
    allowedChainIds: parseAllowedChainIds(env.REFERRAL_ALLOWED_CHAIN_IDS),
    cacheTtlMs: parsePositiveIntEnv(env, 'REFERRAL_CACHE_TTL_MS', DEFAULT_CACHE_TTL_MS, {
      allowZero: true,
    }),
    cacheMaxEntries: parsePositiveIntEnv(
      env,
      'REFERRAL_CACHE_MAX_ENTRIES',
      DEFAULT_CACHE_MAX_ENTRIES,
    ),
    maxInFlight: parsePositiveIntEnv(env, 'REFERRAL_MAX_IN_FLIGHT', DEFAULT_MAX_IN_FLIGHT),
    shutdownGraceMs: parsePositiveIntEnv(
      env,
      'REFERRAL_SHUTDOWN_GRACE_MS',
      DEFAULT_SHUTDOWN_GRACE_MS,
    ),
    rateLimit: {
      windowMs: parsePositiveIntEnv(env, 'REFERRAL_RATE_WINDOW_MS', DEFAULT_RATE_WINDOW_MS),
      globalMax: parsePositiveIntEnv(env, 'REFERRAL_RATE_GLOBAL_MAX', DEFAULT_RATE_GLOBAL_MAX),
      perIpMax: parsePositiveIntEnv(env, 'REFERRAL_RATE_IP_MAX', DEFAULT_RATE_IP_MAX),
      perAddressMax: parsePositiveIntEnv(
        env,
        'REFERRAL_RATE_ADDRESS_MAX',
        DEFAULT_RATE_ADDRESS_MAX,
      ),
      redisRestUrl,
      redisRestToken,
    },
  };
}

export function loadReferralBackupConfig(
  env: Record<string, string | undefined>,
): ReferralBackupConfig {
  const accountId = env.REFERRAL_BACKUP_R2_ACCOUNT_ID?.trim() ?? '';
  const accessKeyId = env.REFERRAL_BACKUP_R2_ACCESS_KEY_ID?.trim() ?? '';
  const secretAccessKey = env.REFERRAL_BACKUP_R2_SECRET_ACCESS_KEY?.trim() ?? '';
  const bucket = env.REFERRAL_BACKUP_R2_BUCKET?.trim() ?? '';
  if (
    accountId.length === 0 ||
    accessKeyId.length === 0 ||
    secretAccessKey.length === 0 ||
    bucket.length === 0
  ) {
    throw new ReferralConfigError(
      'REFERRAL_BACKUP_R2_ACCOUNT_ID, REFERRAL_BACKUP_R2_ACCESS_KEY_ID, REFERRAL_BACKUP_R2_SECRET_ACCESS_KEY, and REFERRAL_BACKUP_R2_BUCKET are required',
    );
  }
  const rawEndpoint =
    env.REFERRAL_BACKUP_R2_ENDPOINT?.trim() || `https://${accountId}.r2.cloudflarestorage.com`;
  let parsedEndpoint: URL;
  try {
    parsedEndpoint = new URL(rawEndpoint);
  } catch {
    throw new ReferralConfigError('REFERRAL_BACKUP_R2_ENDPOINT must be a valid URL');
  }
  const loopback =
    parsedEndpoint.hostname === '127.0.0.1' ||
    parsedEndpoint.hostname === 'localhost' ||
    parsedEndpoint.hostname === '[::1]';
  if (parsedEndpoint.protocol !== 'https:' && !(parsedEndpoint.protocol === 'http:' && loopback)) {
    throw new ReferralConfigError(
      'REFERRAL_BACKUP_R2_ENDPOINT must use HTTPS (HTTP allowed for loopback only)',
    );
  }
  const rawPrefix = (env.REFERRAL_BACKUP_R2_PREFIX?.trim() || DEFAULT_BACKUP_PREFIX)
    .replace(/^\/+/, '')
    .replace(/\/+$/, '');
  if (!/^[a-zA-Z0-9._/-]+$/.test(rawPrefix) || rawPrefix.includes('..')) {
    throw new ReferralConfigError('REFERRAL_BACKUP_R2_PREFIX contains invalid characters');
  }
  const retentionDays = parsePositiveIntEnv(
    env,
    'REFERRAL_BACKUP_RETENTION_DAYS',
    DEFAULT_BACKUP_RETENTION_DAYS,
  );
  const healthcheckUrl = env.REFERRAL_BACKUP_HEALTHCHECK_URL?.trim() || undefined;
  if (healthcheckUrl !== undefined) {
    try {
      const parsed = new URL(healthcheckUrl);
      if (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') {
        throw new Error('bad protocol');
      }
    } catch {
      throw new ReferralConfigError('REFERRAL_BACKUP_HEALTHCHECK_URL must be a valid HTTP(S) URL');
    }
  }
  return {
    accountId,
    accessKeyId,
    secretAccessKey,
    bucket,
    prefix: rawPrefix,
    endpoint: rawEndpoint.replace(/\/+$/, ''),
    retentionDays,
    healthcheckUrl,
  };
}

import { NOTIFY_MAX_ADDRESSES_PER_CHAT } from './auth.ts';

export const NOTIFY_API_BASE_PATH = '/v1/notify';
export const NOTIFY_ADVISORY_LOCK_KEY = 742_119_025;
export const NOTIFY_HEARTBEAT_ID = 'notify-worker';

const DEFAULT_SHUTDOWN_GRACE_MS = 20_000;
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

export function parseBotUsername(env: Record<string, string | undefined>): string {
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
      'NOTIFY_POLL_TIMEOUT_SECONDS',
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

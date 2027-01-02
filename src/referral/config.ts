export const REFERRAL_API_BASE_PATH = '/v1/referral';
const DEFAULT_BACKUP_PREFIX = 'referral-codes';
const DEFAULT_BACKUP_RETENTION_DAYS = 90;

export class ReferralConfigError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ReferralConfigError';
  }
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
): number {
  const raw = env[name]?.trim();
  if (raw === undefined || raw === '') return fallback;
  if (!/^[0-9]+$/.test(raw)) {
    throw new ReferralConfigError(`${name} must be an integer`);
  }
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new ReferralConfigError(`${name} must be >= 1`);
  }
  return value;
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

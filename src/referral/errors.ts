export type ReferralErrorCode =
  | 'UNAUTHORIZED'
  | 'INVALID_REQUEST'
  | 'INVALID_SIGNATURE'
  | 'EXPIRED_SIGNATURE'
  | 'NOT_FOUND'
  | 'RATE_LIMITED'
  | 'RATE_LIMIT_UNAVAILABLE'
  | 'SERVICE_UNAVAILABLE'
  | 'INTERNAL_ERROR';

export const REFERRAL_ERROR_CODES: readonly ReferralErrorCode[] = [
  'UNAUTHORIZED',
  'INVALID_REQUEST',
  'INVALID_SIGNATURE',
  'EXPIRED_SIGNATURE',
  'NOT_FOUND',
  'RATE_LIMITED',
  'RATE_LIMIT_UNAVAILABLE',
  'SERVICE_UNAVAILABLE',
  'INTERNAL_ERROR',
] as const;

const ERROR_STATUS: Record<ReferralErrorCode, number> = {
  UNAUTHORIZED: 401,
  INVALID_REQUEST: 400,
  INVALID_SIGNATURE: 401,
  EXPIRED_SIGNATURE: 401,
  NOT_FOUND: 404,
  RATE_LIMITED: 429,
  RATE_LIMIT_UNAVAILABLE: 503,
  SERVICE_UNAVAILABLE: 503,
  INTERNAL_ERROR: 500,
};

export class ReferralError extends Error {
  readonly code: ReferralErrorCode;
  readonly status: number;
  readonly details: Record<string, unknown>;

  constructor(
    code: ReferralErrorCode,
    message: string,
    details: Record<string, unknown> = {},
    statusOverride?: number,
  ) {
    super(message);
    this.name = 'ReferralError';
    this.code = code;
    this.status = statusOverride ?? ERROR_STATUS[code];
    this.details = details;
  }
}

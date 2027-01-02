export type NotifyErrorCode =
  | 'UNAUTHORIZED'
  | 'INVALID_REQUEST'
  | 'INVALID_SIGNATURE'
  | 'EXPIRED_SIGNATURE'
  | 'NONCE_REUSED'
  | 'NOT_FOUND'
  | 'RATE_LIMITED'
  | 'RATE_LIMIT_UNAVAILABLE'
  | 'SERVICE_UNAVAILABLE'
  | 'INTERNAL_ERROR';

export const NOTIFY_ERROR_CODES: readonly NotifyErrorCode[] = [
  'UNAUTHORIZED',
  'INVALID_REQUEST',
  'INVALID_SIGNATURE',
  'EXPIRED_SIGNATURE',
  'NONCE_REUSED',
  'NOT_FOUND',
  'RATE_LIMITED',
  'RATE_LIMIT_UNAVAILABLE',
  'SERVICE_UNAVAILABLE',
  'INTERNAL_ERROR',
] as const;

const ERROR_STATUS: Record<NotifyErrorCode, number> = {
  UNAUTHORIZED: 401,
  INVALID_REQUEST: 400,
  INVALID_SIGNATURE: 401,
  EXPIRED_SIGNATURE: 401,
  NONCE_REUSED: 409,
  NOT_FOUND: 404,
  RATE_LIMITED: 429,
  RATE_LIMIT_UNAVAILABLE: 503,
  SERVICE_UNAVAILABLE: 503,
  INTERNAL_ERROR: 500,
};

export class NotifyError extends Error {
  readonly code: NotifyErrorCode;
  readonly status: number;
  readonly details: Record<string, unknown>;

  constructor(
    code: NotifyErrorCode,
    message: string,
    details: Record<string, unknown> = {},
    statusOverride?: number,
  ) {
    super(message);
    this.name = 'NotifyError';
    this.code = code;
    this.status = statusOverride ?? ERROR_STATUS[code];
    this.details = details;
  }
}

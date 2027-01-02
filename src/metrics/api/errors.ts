import type { ErrorCode } from './contract.ts';

const STATUS_BY_CODE: Readonly<Record<ErrorCode, number>> = {
  UNAUTHORIZED: 401,
  INVALID_REQUEST: 400,
  NOT_FOUND: 404,
  METHOD_NOT_ALLOWED: 405,
  PAYLOAD_TOO_LARGE: 413,
  UNSUPPORTED_MEDIA_TYPE: 415,
  NOT_READY: 503,
  UNAVAILABLE: 503,
  TIMEOUT: 504,
  BUSY: 503,
  INTERNAL_ERROR: 500,
};

export class MetricsApiError extends Error {
  readonly code: ErrorCode;
  readonly status: number;

  constructor(code: ErrorCode, message: string) {
    super(message);
    this.name = 'MetricsApiError';
    this.code = code;
    this.status = STATUS_BY_CODE[code];
  }
}

export function errorStatus(code: ErrorCode): number {
  return STATUS_BY_CODE[code];
}

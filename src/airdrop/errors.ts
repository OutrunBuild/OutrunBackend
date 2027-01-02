export type AirdropErrorCode =
  | 'INVALID_REQUEST'
  | 'INVALID_SIGNATURE'
  | 'INTENT_EXPIRED'
  | 'INTENT_REPLAY'
  | 'ELIGIBILITY_NOT_FOUND'
  | 'CHAIN_NOT_SUPPORTED'
  | 'CHAIN_LOCK_CONFLICT'
  | 'SNAPSHOT_NOT_ACTIVE'
  | 'CAMPAIGN_NOT_ACTIVE'
  | 'CAMPAIGN_PAUSED'
  | 'ALREADY_CLAIMED'
  | 'SOLANA_BINDING_NOT_FOUND'
  | 'SOLANA_BINDING_CONFLICT'
  | 'VOUCHER_NOT_FOUND'
  | 'VOUCHER_ALREADY_USED'
  | 'VOUCHER_POOL_PAUSED'
  | 'TX_PENDING'
  | 'TX_VERIFICATION_FAILED'
  | 'SIGNER_UNAVAILABLE'
  | 'RPC_UNAVAILABLE'
  | 'CONFIG_MISMATCH'
  | 'RATE_LIMITED'
  | 'UNAUTHORIZED'
  | 'NOT_FOUND';

const STATUS: Readonly<Record<AirdropErrorCode, number>> = {
  INVALID_REQUEST: 400,
  INVALID_SIGNATURE: 400,
  INTENT_EXPIRED: 400,
  INTENT_REPLAY: 409,
  ELIGIBILITY_NOT_FOUND: 404,
  CHAIN_NOT_SUPPORTED: 422,
  CHAIN_LOCK_CONFLICT: 409,
  SNAPSHOT_NOT_ACTIVE: 503,
  CAMPAIGN_NOT_ACTIVE: 409,
  CAMPAIGN_PAUSED: 409,
  ALREADY_CLAIMED: 409,
  SOLANA_BINDING_NOT_FOUND: 404,
  SOLANA_BINDING_CONFLICT: 409,
  VOUCHER_NOT_FOUND: 404,
  VOUCHER_ALREADY_USED: 409,
  VOUCHER_POOL_PAUSED: 409,
  TX_PENDING: 202,
  TX_VERIFICATION_FAILED: 409,
  SIGNER_UNAVAILABLE: 503,
  RPC_UNAVAILABLE: 503,
  CONFIG_MISMATCH: 503,
  RATE_LIMITED: 429,
  UNAUTHORIZED: 401,
  NOT_FOUND: 404,
};

export class AirdropError extends Error {
  readonly code: AirdropErrorCode;
  readonly status: number;
  readonly details: Record<string, unknown>;

  constructor(
    code: AirdropErrorCode,
    message: string,
    details: Record<string, unknown> = {},
    status?: number,
  ) {
    super(message);
    this.name = 'AirdropError';
    this.code = code;
    this.status = status ?? STATUS[code];
    this.details = details;
  }
}
